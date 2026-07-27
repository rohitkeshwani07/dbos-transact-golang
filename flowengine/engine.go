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
	// PersistWorkers is the number of background goroutines that mirror hot
	// state to the durable HistoryStore. Defaults to 8.
	PersistWorkers int
	// PersistBuffer is the capacity of the write-behind queue. When full, the
	// hot path blocks (backpressure) rather than dropping durable writes.
	// Defaults to 8192.
	PersistBuffer int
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
	persistWorkers    int
	persistBuffer     int
	logger            *slog.Logger

	now func() time.Time

	mu       sync.RWMutex
	registry map[string]workflowFunc

	cancel context.CancelFunc
	wg     sync.WaitGroup

	// Write-behind persistence: hot-path writes go to the StateStore (Redis)
	// synchronously and are mirrored to the HistoryStore (Postgres) here. Tasks
	// are sharded by workflow ID across per-worker queues so that all durable
	// writes for a given workflow are applied in submission order (insert →
	// start → steps → complete), keeping the durable mirror consistent.
	persistShards []chan func(context.Context)
	persistWG     sync.WaitGroup // tracks queued + in-flight durable writes
	persistPool   sync.WaitGroup // tracks persistence worker goroutines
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
	if cfg.PersistWorkers <= 0 {
		cfg.PersistWorkers = 8
	}
	if cfg.PersistBuffer <= 0 {
		cfg.PersistBuffer = 8192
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
		persistWorkers:    cfg.PersistWorkers,
		persistBuffer:     cfg.PersistBuffer,
		logger:            cfg.Logger,
		now:               time.Now,
		registry:          make(map[string]workflowFunc),
	}, nil
}

// persistShardFor maps a workflow ID to a persistence shard so that all durable
// writes for the same workflow are serialized on one worker, preserving order.
func (e *Engine) persistShardFor(id string) chan func(context.Context) {
	var h uint32 = 2166136261
	for i := 0; i < len(id); i++ { // FNV-1a
		h ^= uint32(id[i])
		h *= 16777619
	}
	return e.persistShards[h%uint32(len(e.persistShards))]
}

// persist submits a durable write for workflow id to its ordered write-behind
// queue. The write runs on a background goroutine against a context that
// outlives the request, so the hot path returns without waiting on the
// HistoryStore. It blocks only if the shard buffer is full (backpressure),
// which both bounds memory and preserves per-workflow ordering.
func (e *Engine) persist(id, label string, fn func(context.Context) error) {
	e.persistWG.Add(1)
	task := func(ctx context.Context) {
		defer e.persistWG.Done()
		if err := fn(ctx); err != nil {
			e.logger.Error("flowengine durable write failed", "op", label, "workflow_id", id, "error", err)
		}
	}
	e.persistShardFor(id) <- task
}

func (e *Engine) persistWorker(ctx context.Context, shard chan func(context.Context)) {
	defer e.persistPool.Done()
	for task := range shard {
		task(ctx)
	}
}

// Sync blocks until all durable writes submitted so far have been applied to
// the HistoryStore. It is primarily useful in tests that inspect the history
// store directly after driving the engine.
func (e *Engine) Sync() {
	e.persistWG.Wait()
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
	explicitID := opt.WorkflowID != ""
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

	// Idempotency only matters when the caller supplied an explicit ID; an
	// auto-generated UUID cannot collide, so we skip the existence check on the
	// common path. For an explicit reuse, do not duplicate an existing record;
	// only re-enqueue if it is still runnable.
	if explicitID {
		if existing, ok, err := e.state.GetExecution(ctx, id); err != nil {
			return "", err
		} else if ok {
			if !existing.Status.Terminal() {
				if err := e.state.Enqueue(ctx, queue, id); err != nil {
					return "", err
				}
			}
			return id, nil
		}
	}

	// Write the hot record to the StateStore (the hot-path source of truth),
	// enqueue it, and mirror the durable insert to the HistoryStore in the
	// background.
	if err := e.state.PutExecution(ctx, ExecutionState{
		ID: id, Name: name, Queue: queue, Input: encoded, Status: StatusPending,
	}); err != nil {
		return "", err
	}
	if err := e.state.Enqueue(ctx, queue, id); err != nil {
		return "", err
	}
	createdAt := e.now()
	e.persist(id, "insert", func(ctx context.Context) error {
		_, err := e.history.InsertExecution(ctx, ExecutionRecord{
			ID: id, Name: name, Status: StatusPending, Queue: queue,
			Input: encoded, CreatedAt: createdAt,
		})
		return err
	})
	return id, nil
}

// Start launches the worker pool and the scheduler. It returns immediately;
// call Shutdown to stop. Recovery of orphaned work is performed once at start.
func (e *Engine) Start(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	e.cancel = cancel

	// Persistence workers use a background context so durable mirror writes
	// complete even after the request that queued them returns. Each worker owns
	// one shard so per-workflow write order is preserved.
	e.persistShards = make([]chan func(context.Context), e.persistWorkers)
	for i := 0; i < e.persistWorkers; i++ {
		shard := make(chan func(context.Context), e.persistBuffer)
		e.persistShards[i] = shard
		e.persistPool.Add(1)
		go e.persistWorker(context.Background(), shard)
	}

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

// Shutdown stops workers and the scheduler, then drains all pending durable
// writes to the HistoryStore before returning.
func (e *Engine) Shutdown() {
	if e.cancel != nil {
		e.cancel()
	}
	e.wg.Wait()
	// All executions have finished submitting durable writes; drain them.
	e.persistWG.Wait()
	for _, shard := range e.persistShards {
		close(shard)
	}
	e.persistPool.Wait()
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

	// Atomically claim the hot record in Redis: mark it RUNNING, bump attempts,
	// and read it back in one round trip. nil means it is gone or already
	// terminal. The durable "started" mirror is written behind us.
	exec, err := e.state.ClaimExecution(ctx, id)
	if err != nil {
		e.logger.Error("flowengine claim execution failed", "workflow_id", id, "error", err)
		return
	}
	if exec == nil {
		return
	}
	attempts := exec.Attempts
	e.persist(id, "start", func(ctx context.Context) error {
		_, err := e.history.StartExecution(ctx, id, e.now())
		return err
	})

	fn, ok := e.lookup(exec.Name)
	if !ok {
		e.logger.Error("flowengine workflow not registered", "name", exec.Name, "workflow_id", id)
		e.finish(ctx, id, StatusError, nil, fmt.Sprintf("workflow %q not registered", exec.Name))
		return
	}

	// Only a resume (Attempts > 1) needs prior step results. Read them from the
	// hot store first; fall back to the durable history when the hot record was
	// lost (e.g. recovery from Postgres after a Redis flush).
	completed := make(map[int]StepResult)
	if attempts > 1 {
		steps, err := e.loadSteps(ctx, id)
		if err != nil {
			e.logger.Error("flowengine load steps failed", "workflow_id", id, "error", err)
			return
		}
		completed = steps
	}

	w := &WorkflowContext{
		ctx:        ctx,
		engine:     e,
		workflowID: id,
		name:       exec.Name,
		completed:  completed,
	}

	output, runErr := fn(w, exec.Input)
	if runErr != nil {
		e.finish(ctx, id, StatusError, nil, runErr.Error())
		return
	}
	e.finish(ctx, id, StatusCompleted, output, "")
}

// loadSteps returns memoized step results, preferring the hot store and falling
// back to the durable history if the hot record is empty.
func (e *Engine) loadSteps(ctx context.Context, id string) (map[int]StepResult, error) {
	hot, err := e.state.GetSteps(ctx, id)
	if err != nil {
		return nil, err
	}
	if len(hot) > 0 {
		return hot, nil
	}
	rows, err := e.history.GetSteps(ctx, id)
	if err != nil {
		return nil, err
	}
	out := make(map[int]StepResult, len(rows))
	for _, s := range rows {
		out[s.StepID] = StepResult{Output: s.Output, Error: s.Error}
	}
	return out, nil
}

// finish writes the terminal outcome to the hot store, signals waiters with the
// result, and mirrors the completion to the durable history in the background.
func (e *Engine) finish(ctx context.Context, id string, status WorkflowStatus, output []byte, errStr string) {
	_ = e.state.FinalizeExecution(ctx, id, status, output, errStr)
	e.persist(id, "complete", func(ctx context.Context) error {
		return e.history.CompleteExecution(ctx, id, status, output, errStr, e.now())
	})
}

// Recover re-enqueues executions that were left non-terminal, for example
// because a worker crashed mid-flight. It unions incomplete work from the hot
// StateStore (the common case) with the durable HistoryStore (which also covers
// records whose hot copy was lost), hydrating the hot store from history when
// needed so a worker can run them. Step checkpoints make re-execution resume
// rather than restart.
func (e *Engine) Recover(ctx context.Context) error {
	seen := make(map[string]bool)
	enqueue := func(id, queue string) error {
		if seen[id] {
			return nil
		}
		seen[id] = true
		if queue == "" {
			queue = e.queue
		}
		return e.state.Enqueue(ctx, queue, id)
	}

	hotIDs, err := e.state.ListIncomplete(ctx)
	if err != nil {
		return err
	}
	for _, id := range hotIDs {
		st, ok, err := e.state.GetExecution(ctx, id)
		if err != nil {
			return err
		}
		queue := e.queue
		if ok {
			queue = st.Queue
		}
		if err := enqueue(id, queue); err != nil {
			return err
		}
	}

	durable, err := e.history.ListIncomplete(ctx)
	if err != nil {
		return err
	}
	for _, rec := range durable {
		if !seen[rec.ID] {
			// Hydrate the hot record from durable history so the worker can run
			// it entirely from the StateStore.
			if _, ok, err := e.state.GetExecution(ctx, rec.ID); err != nil {
				return err
			} else if !ok {
				if err := e.state.PutExecution(ctx, ExecutionState{
					ID: rec.ID, Name: rec.Name, Queue: rec.Queue, Input: rec.Input,
					Status: rec.Status, Attempts: rec.Attempts,
				}); err != nil {
					return err
				}
			}
		}
		if err := enqueue(rec.ID, rec.Queue); err != nil {
			return err
		}
	}
	return nil
}

// GetStatus returns the current status of a workflow, preferring the hot
// StateStore and falling back to durable history.
func (e *Engine) GetStatus(ctx context.Context, id string) (WorkflowStatus, error) {
	if st, ok, err := e.state.GetExecution(ctx, id); err == nil && ok {
		return st.Status, nil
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
// output, or the workflow's error. On the happy path the terminal result is
// delivered through the StateStore's completion signal, so no history read is
// needed. If the signal times out (e.g. it was missed, or the result was
// produced and expired before this call), it falls back to the durable history.
func (e *Engine) Await(ctx context.Context, id string) ([]byte, error) {
	for {
		res, err := e.state.WaitCompletion(ctx, id, e.pollInterval)
		if err == nil {
			return terminalResult(id, res.Status, res.Output, res.Error)
		}
		if !errors.Is(err, ErrQueueEmpty) {
			return nil, err
		}
		// Timed out waiting for a signal: reconcile against the hot store, then
		// the durable history.
		if st, ok, err := e.state.GetExecution(ctx, id); err != nil {
			return nil, err
		} else if ok {
			if st.Status.Terminal() {
				return terminalResult(id, st.Status, st.Output, st.Error)
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			continue
		}
		exec, err := e.history.GetExecution(ctx, id)
		if err != nil {
			return nil, err
		}
		if exec == nil {
			return nil, ErrNotFound
		}
		if exec.Status.Terminal() {
			return terminalResult(id, exec.Status, exec.Output, exec.Error)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
}

func terminalResult(id string, status WorkflowStatus, output []byte, errStr string) ([]byte, error) {
	switch status {
	case StatusCompleted:
		return output, nil
	case StatusError:
		return nil, fmt.Errorf("%s", errStr)
	case StatusCancelled:
		return nil, fmt.Errorf("workflow %s cancelled", id)
	default:
		return nil, fmt.Errorf("workflow %s not terminal: %s", id, status)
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
