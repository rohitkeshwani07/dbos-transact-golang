package flowengine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/robfig/cron/v3"
)

// ErrNotFound is returned when a workflow execution does not exist.
var ErrNotFound = errors.New("flowengine: workflow not found")

// defaultQueue is the queue used when a workflow is enqueued without an
// explicit queue name.
const defaultQueue = "default"

type workflowFunc func(w *WorkflowContext, input []byte) ([]byte, error)

// Config configures an Engine.
type Config struct {
	// State is the hot-state backend (Redis). Required.
	State StateStore
	// History is the durable execution-history backend (Postgres). Required.
	History HistoryStore
	// Workers is the number of concurrent worker goroutines. Defaults to 4.
	Workers int
	// Queue is the queue workers pull from. Defaults to "default".
	Queue string
	// LockTTL bounds how long a single worker may hold a workflow's execution
	// lock. Defaults to 60s.
	LockTTL time.Duration
	// PollInterval is how often Await polls for workflow completion. Defaults
	// to 50ms.
	PollInterval time.Duration
	// SchedulerInterval is how often the scheduler checks for due schedules.
	// Defaults to 1s. It is intentionally decoupled from PollInterval so that a
	// fast Await poll does not translate into a high-frequency scan of the
	// schedules table.
	SchedulerInterval time.Duration
	// Logger is used for internal logging. Defaults to slog.Default().
	Logger *slog.Logger
}

// Engine is a durable workflow engine. Register workflows with
// RegisterWorkflow, enqueue executions with Enqueue, and start workers with
// Start.
type Engine struct {
	state   StateStore
	history HistoryStore

	workers           int
	queue             string
	lockTTL           time.Duration
	pollInterval      time.Duration
	schedulerInterval time.Duration
	logger            *slog.Logger

	now func() time.Time

	mu       sync.RWMutex
	registry map[string]workflowFunc

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewEngine constructs an Engine from cfg.
func NewEngine(cfg Config) (*Engine, error) {
	if cfg.State == nil {
		return nil, errors.New("flowengine: Config.State is required")
	}
	if cfg.History == nil {
		return nil, errors.New("flowengine: Config.History is required")
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 4
	}
	if cfg.Queue == "" {
		cfg.Queue = defaultQueue
	}
	if cfg.LockTTL <= 0 {
		cfg.LockTTL = 60 * time.Second
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 50 * time.Millisecond
	}
	if cfg.SchedulerInterval <= 0 {
		cfg.SchedulerInterval = time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Engine{
		state:             cfg.State,
		history:           cfg.History,
		workers:           cfg.Workers,
		queue:             cfg.Queue,
		lockTTL:           cfg.LockTTL,
		pollInterval:      cfg.PollInterval,
		schedulerInterval: cfg.SchedulerInterval,
		logger:            cfg.Logger,
		now:               time.Now,
		registry:          make(map[string]workflowFunc),
	}, nil
}

// Migrate initializes the durable history schema.
func (e *Engine) Migrate(ctx context.Context) error {
	return e.history.Migrate(ctx)
}

// RegisterWorkflow registers a typed workflow function under name. The input
// and output types are serialized with encoding/json. Registration is not safe
// to call concurrently with Start.
func RegisterWorkflow[I, O any](e *Engine, name string, fn func(*WorkflowContext, I) (O, error)) {
	wrapped := func(w *WorkflowContext, input []byte) ([]byte, error) {
		var in I
		if len(input) > 0 {
			if err := json.Unmarshal(input, &in); err != nil {
				return nil, fmt.Errorf("flowengine: decoding input for %q: %w", name, err)
			}
		}
		out, err := fn(w, in)
		if err != nil {
			return nil, err
		}
		encoded, err := json.Marshal(out)
		if err != nil {
			return nil, fmt.Errorf("flowengine: encoding output for %q: %w", name, err)
		}
		return encoded, nil
	}
	e.mu.Lock()
	e.registry[name] = wrapped
	e.mu.Unlock()
}

func (e *Engine) lookup(name string) (workflowFunc, bool) {
	e.mu.RLock()
	fn, ok := e.registry[name]
	e.mu.RUnlock()
	return fn, ok
}

// EnqueueOptions customizes an Enqueue call.
type EnqueueOptions struct {
	// WorkflowID assigns a specific ID. If empty, a UUID is generated. Reusing
	// an ID makes enqueue idempotent: an existing execution is not duplicated.
	WorkflowID string
	// Queue overrides the engine's default queue for this execution.
	Queue string
}

// Enqueue durably records a new workflow execution and pushes it onto the work
// queue. It returns the workflow ID. The workflow does not run until a worker
// picks it up (see Start).
func (e *Engine) Enqueue(ctx context.Context, name string, input any, opts ...EnqueueOptions) (string, error) {
	var opt EnqueueOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	id := opt.WorkflowID
	if id == "" {
		id = uuid.NewString()
	}
	queue := opt.Queue
	if queue == "" {
		queue = e.queue
	}

	encoded, err := json.Marshal(input)
	if err != nil {
		return "", fmt.Errorf("flowengine: encoding input: %w", err)
	}

	// Idempotency: if an execution with this ID already exists, do not create a
	// duplicate. Re-enqueue only if it is not already terminal.
	if existing, err := e.history.GetExecution(ctx, id); err == nil && existing != nil {
		if !existing.Status.Terminal() {
			if err := e.state.Enqueue(ctx, queue, id); err != nil {
				return "", err
			}
		}
		return id, nil
	}

	rec := ExecutionRecord{
		ID:        id,
		Name:      name,
		Status:    StatusPending,
		Queue:     queue,
		Input:     encoded,
		CreatedAt: e.now(),
	}
	if err := e.history.InsertExecution(ctx, rec); err != nil {
		return "", err
	}
	if err := e.state.SetStatus(ctx, id, StatusPending); err != nil {
		return "", err
	}
	if err := e.state.Enqueue(ctx, queue, id); err != nil {
		return "", err
	}
	return id, nil
}

// Start launches the worker pool and the scheduler. It returns immediately;
// call Shutdown to stop. Recovery of orphaned work is performed once at start.
func (e *Engine) Start(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	e.cancel = cancel

	if err := e.Recover(ctx); err != nil {
		cancel()
		return err
	}

	for i := 0; i < e.workers; i++ {
		e.wg.Add(1)
		go e.worker(runCtx)
	}
	e.wg.Add(1)
	go e.scheduler(runCtx)
	return nil
}

// Shutdown stops workers and the scheduler and waits for them to exit.
func (e *Engine) Shutdown() {
	if e.cancel != nil {
		e.cancel()
	}
	e.wg.Wait()
}

func (e *Engine) worker(ctx context.Context) {
	defer e.wg.Done()
	for {
		if ctx.Err() != nil {
			return
		}
		// Block in whole seconds: Redis BLPOP has one-second timeout
		// granularity. A pushed item unblocks the pop immediately, and context
		// cancellation unblocks it for prompt shutdown, so this only bounds the
		// idle re-poll interval.
		id, err := e.state.Dequeue(ctx, e.queue, time.Second)
		if err != nil {
			if errors.Is(err, ErrQueueEmpty) || errors.Is(err, context.Canceled) {
				continue
			}
			e.logger.Error("flowengine dequeue failed", "error", err)
			continue
		}
		e.execute(ctx, id)
	}
}

func (e *Engine) execute(ctx context.Context, id string) {
	acquired, err := e.state.AcquireLock(ctx, id, e.lockTTL)
	if err != nil {
		e.logger.Error("flowengine lock failed", "workflow_id", id, "error", err)
		return
	}
	if !acquired {
		return // another worker owns this execution
	}
	defer func() { _ = e.state.ReleaseLock(ctx, id) }()

	exec, err := e.history.GetExecution(ctx, id)
	if err != nil || exec == nil {
		e.logger.Error("flowengine load execution failed", "workflow_id", id, "error", err)
		return
	}
	if exec.Status.Terminal() {
		return
	}

	fn, ok := e.lookup(exec.Name)
	if !ok {
		e.logger.Error("flowengine workflow not registered", "name", exec.Name, "workflow_id", id)
		_ = e.history.CompleteExecution(ctx, id, StatusError, nil,
			fmt.Sprintf("workflow %q not registered", exec.Name), e.now())
		_ = e.state.SetStatus(ctx, id, StatusError)
		_ = e.state.SignalCompletion(ctx, id)
		return
	}

	// Only a resume needs prior step results. A first attempt is still PENDING
	// here (MarkStarted, which flips it to RUNNING, runs below and always
	// precedes any step), so it has no checkpoints and we skip the read.
	completed := make(map[int]StepResult)
	if exec.Status != StatusPending {
		steps, err := e.history.GetSteps(ctx, id)
		if err != nil {
			e.logger.Error("flowengine load steps failed", "workflow_id", id, "error", err)
			return
		}
		for _, s := range steps {
			completed[s.StepID] = StepResult{Output: s.Output, Error: s.Error}
		}
	}

	now := e.now()
	if err := e.history.MarkStarted(ctx, id, now); err != nil {
		e.logger.Error("flowengine mark started failed", "workflow_id", id, "error", err)
		return
	}
	_ = e.state.SetStatus(ctx, id, StatusRunning)

	w := &WorkflowContext{
		ctx:        ctx,
		engine:     e,
		workflowID: id,
		name:       exec.Name,
		completed:  completed,
	}

	output, runErr := fn(w, exec.Input)
	if runErr != nil {
		_ = e.history.CompleteExecution(ctx, id, StatusError, nil, runErr.Error(), e.now())
		_ = e.state.SetStatus(ctx, id, StatusError)
		_ = e.state.SignalCompletion(ctx, id)
		return
	}
	_ = e.history.CompleteExecution(ctx, id, StatusCompleted, output, "", e.now())
	_ = e.state.SetStatus(ctx, id, StatusCompleted)
	_ = e.state.SignalCompletion(ctx, id)
}

// Recover re-enqueues executions that were left PENDING or RUNNING, for example
// because a worker crashed mid-flight. Because step results are checkpointed in
// the HistoryStore, re-execution resumes rather than restarts.
func (e *Engine) Recover(ctx context.Context) error {
	incomplete, err := e.history.ListIncomplete(ctx)
	if err != nil {
		return err
	}
	for _, exec := range incomplete {
		queue := exec.Queue
		if queue == "" {
			queue = e.queue
		}
		if err := e.state.Enqueue(ctx, queue, exec.ID); err != nil {
			return err
		}
	}
	return nil
}

// GetStatus returns the current status of a workflow, preferring the live
// StateStore and falling back to durable history.
func (e *Engine) GetStatus(ctx context.Context, id string) (WorkflowStatus, error) {
	if status, ok, err := e.state.GetStatus(ctx, id); err == nil && ok {
		return status, nil
	}
	exec, err := e.history.GetExecution(ctx, id)
	if err != nil {
		return "", err
	}
	if exec == nil {
		return "", ErrNotFound
	}
	return exec.Status, nil
}

// Await blocks until the workflow reaches a terminal state and returns its raw
// output, or the workflow's error. It observes completion event-driven via the
// StateStore's completion signal, falling back to a periodic re-check (bounded
// by PollInterval) so a missed signal cannot hang the caller.
func (e *Engine) Await(ctx context.Context, id string) ([]byte, error) {
	for {
		exec, err := e.history.GetExecution(ctx, id)
		if err != nil {
			return nil, err
		}
		if exec == nil {
			return nil, ErrNotFound
		}
		switch exec.Status {
		case StatusCompleted:
			return exec.Output, nil
		case StatusError:
			return nil, fmt.Errorf("%s", exec.Error)
		case StatusCancelled:
			return nil, fmt.Errorf("workflow %s cancelled", id)
		}
		if err := e.state.WaitCompletion(ctx, id, e.pollInterval); err != nil {
			if errors.Is(err, ErrQueueEmpty) {
				continue // timed-out safety re-check
			}
			return nil, err
		}
	}
}

// AwaitResult is a typed convenience wrapper over Await that decodes the output.
func AwaitResult[O any](ctx context.Context, e *Engine, id string) (O, error) {
	var out O
	raw, err := e.Await(ctx, id)
	if err != nil {
		return out, err
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &out); err != nil {
			return out, fmt.Errorf("flowengine: decoding result: %w", err)
		}
	}
	return out, nil
}

// RegisterSchedule installs (or updates) a cron-driven schedule that enqueues
// workflowName with input on each firing. cronExpr uses standard 5-field cron
// syntax.
func (e *Engine) RegisterSchedule(ctx context.Context, name, cronExpr, workflowName string, input any) error {
	schedule, err := cron.ParseStandard(cronExpr)
	if err != nil {
		return fmt.Errorf("flowengine: invalid cron %q: %w", cronExpr, err)
	}
	encoded, err := json.Marshal(input)
	if err != nil {
		return fmt.Errorf("flowengine: encoding schedule input: %w", err)
	}
	return e.history.UpsertSchedule(ctx, ScheduleRecord{
		Name:         name,
		Cron:         cronExpr,
		WorkflowName: workflowName,
		Input:        encoded,
		NextFireAt:   schedule.Next(e.now()),
	})
}

func (e *Engine) scheduler(ctx context.Context) {
	defer e.wg.Done()
	ticker := time.NewTicker(e.schedulerInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			e.fireDueSchedules(ctx)
		}
	}
}

func (e *Engine) fireDueSchedules(ctx context.Context) {
	schedules, err := e.history.ListSchedules(ctx)
	if err != nil {
		e.logger.Error("flowengine list schedules failed", "error", err)
		return
	}
	now := e.now()
	for _, s := range schedules {
		if s.NextFireAt.After(now) {
			continue
		}
		parsed, err := cron.ParseStandard(s.Cron)
		if err != nil {
			e.logger.Error("flowengine invalid schedule cron", "schedule", s.Name, "error", err)
			continue
		}
		next := parsed.Next(now)
		// Claim the firing by advancing the schedule first; if another node
		// already advanced it, our stale NextFireAt means we skip.
		if err := e.history.UpdateScheduleFired(ctx, s.Name, now, next); err != nil {
			e.logger.Error("flowengine advance schedule failed", "schedule", s.Name, "error", err)
			continue
		}
		var input any
		if len(s.Input) > 0 {
			_ = json.Unmarshal(s.Input, &input)
		}
		if _, err := e.Enqueue(ctx, s.WorkflowName, input); err != nil {
			e.logger.Error("flowengine enqueue scheduled workflow failed", "schedule", s.Name, "error", err)
		}
	}
}
