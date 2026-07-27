// Package memstore provides in-memory implementations of the flowengine
// StateStore and HistoryStore interfaces. They are used for fast, deterministic
// unit tests that do not require Redis or Postgres, and as a reference for the
// semantics the real backends must satisfy.
package memstore

import (
	"context"
	"sort"
	"sync"
	"time"

	fe "github.com/dbos-inc/dbos-transact-golang/flowengine"
)

// State is an in-memory flowengine.StateStore.
type State struct {
	mu      sync.Mutex
	execs   map[string]*fe.ExecutionState
	queues  map[string][]string
	locks   map[string]time.Time
	done    map[string]chan struct{}
	results map[string]*fe.CompletionResult
	steps   map[string]map[int]fe.StepResult
}

// NewState returns an empty in-memory StateStore.
func NewState() *State {
	return &State{
		execs:   make(map[string]*fe.ExecutionState),
		queues:  make(map[string][]string),
		locks:   make(map[string]time.Time),
		done:    make(map[string]chan struct{}),
		results: make(map[string]*fe.CompletionResult),
		steps:   make(map[string]map[int]fe.StepResult),
	}
}

func (s *State) doneChan(workflowID string) chan struct{} {
	ch, ok := s.done[workflowID]
	if !ok {
		ch = make(chan struct{})
		s.done[workflowID] = ch
	}
	return ch
}

func (s *State) signal(workflowID string, result fe.CompletionResult) {
	r := result
	s.results[workflowID] = &r
	ch := s.doneChan(workflowID)
	select {
	case <-ch: // already closed
	default:
		close(ch)
	}
}

func (s *State) WaitCompletion(ctx context.Context, workflowID string, timeout time.Duration) (*fe.CompletionResult, error) {
	s.mu.Lock()
	ch := s.doneChan(workflowID)
	s.mu.Unlock()
	select {
	case <-ch:
		s.mu.Lock()
		r := s.results[workflowID]
		s.mu.Unlock()
		return r, nil
	case <-time.After(timeout):
		return nil, fe.ErrQueueEmpty
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *State) PutExecution(_ context.Context, state fe.ExecutionState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := state
	s.execs[state.ID] = &cp
	return nil
}

func (s *State) GetExecution(_ context.Context, workflowID string) (*fe.ExecutionState, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.execs[workflowID]
	if !ok {
		return nil, false, nil
	}
	cp := *e
	return &cp, true, nil
}

func (s *State) ClaimExecution(_ context.Context, workflowID string) (*fe.ExecutionState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.execs[workflowID]
	if !ok || e.Status.Terminal() {
		return nil, nil
	}
	e.Status = fe.StatusRunning
	e.Attempts++
	cp := *e
	return &cp, nil
}

func (s *State) FinalizeExecution(_ context.Context, workflowID string, status fe.WorkflowStatus, output []byte, errStr string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.execs[workflowID]; ok {
		e.Status = status
		e.Output = output
		e.Error = errStr
	}
	s.signal(workflowID, fe.CompletionResult{Status: status, Output: output, Error: errStr})
	return nil
}

func (s *State) ListIncomplete(_ context.Context) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for id, e := range s.execs {
		if !e.Status.Terminal() {
			out = append(out, id)
		}
	}
	return out, nil
}

func (s *State) RecordStep(_ context.Context, workflowID string, stepID int, result fe.StepResult) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.steps[workflowID]
	if !ok {
		m = make(map[int]fe.StepResult)
		s.steps[workflowID] = m
	}
	if _, exists := m[stepID]; !exists {
		m[stepID] = result // first write wins
	}
	return nil
}

func (s *State) GetSteps(_ context.Context, workflowID string) (map[int]fe.StepResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[int]fe.StepResult, len(s.steps[workflowID]))
	for k, v := range s.steps[workflowID] {
		out[k] = v
	}
	return out, nil
}

func (s *State) Enqueue(_ context.Context, queue, workflowID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queues[queue] = append(s.queues[queue], workflowID)
	return nil
}

func (s *State) Dequeue(ctx context.Context, queue string, timeout time.Duration) (string, error) {
	deadline := time.Now().Add(timeout)
	for {
		s.mu.Lock()
		q := s.queues[queue]
		if len(q) > 0 {
			id := q[0]
			s.queues[queue] = q[1:]
			s.mu.Unlock()
			return id, nil
		}
		s.mu.Unlock()

		if time.Now().After(deadline) {
			return "", fe.ErrQueueEmpty
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func (s *State) AcquireLock(_ context.Context, workflowID string, ttl time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if exp, ok := s.locks[workflowID]; ok && time.Now().Before(exp) {
		return false, nil
	}
	s.locks[workflowID] = time.Now().Add(ttl)
	return true, nil
}

func (s *State) ReleaseLock(_ context.Context, workflowID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.locks, workflowID)
	return nil
}

func (s *State) Close() error { return nil }

// History is an in-memory flowengine.HistoryStore.
type History struct {
	mu         sync.Mutex
	executions map[string]*fe.ExecutionRecord
	steps      map[string][]fe.StepRecord
	schedules  map[string]fe.ScheduleRecord
	timers     map[string]fe.TimerRecord
	order      []string // insertion order of executions
}

// NewHistory returns an empty in-memory HistoryStore.
func NewHistory() *History {
	return &History{
		executions: make(map[string]*fe.ExecutionRecord),
		steps:      make(map[string][]fe.StepRecord),
		schedules:  make(map[string]fe.ScheduleRecord),
		timers:     make(map[string]fe.TimerRecord),
	}
}

func (h *History) Migrate(context.Context) error { return nil }

func (h *History) InsertExecution(_ context.Context, rec fe.ExecutionRecord) (bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.executions[rec.ID]; ok {
		return false, nil // idempotent: already exists
	}
	cp := rec
	h.executions[rec.ID] = &cp
	h.order = append(h.order, rec.ID)
	return true, nil
}

func (h *History) StartExecution(_ context.Context, id string, at time.Time) (*fe.ExecutionRecord, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	rec, ok := h.executions[id]
	if !ok || rec.Status.Terminal() {
		return nil, nil
	}
	if rec.StartedAt == nil {
		t := at
		rec.StartedAt = &t
	}
	rec.Status = fe.StatusRunning
	rec.Attempts++
	cp := *rec
	return &cp, nil
}

func (h *History) CompleteExecution(_ context.Context, id string, status fe.WorkflowStatus, output []byte, errStr string, at time.Time) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	rec, ok := h.executions[id]
	if !ok {
		return fe.ErrNotFound
	}
	rec.Status = status
	rec.Output = output
	rec.Error = errStr
	t := at
	rec.CompletedAt = &t
	return nil
}

func (h *History) GetExecution(_ context.Context, id string) (*fe.ExecutionRecord, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	rec, ok := h.executions[id]
	if !ok {
		return nil, nil
	}
	cp := *rec
	return &cp, nil
}

func (h *History) ListExecutions(_ context.Context, filter fe.ListFilter) ([]fe.ExecutionRecord, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []fe.ExecutionRecord
	for _, id := range h.order {
		rec := h.executions[id]
		if filter.Status != "" && rec.Status != filter.Status {
			continue
		}
		if filter.Name != "" && rec.Name != filter.Name {
			continue
		}
		out = append(out, *rec)
		if filter.Limit > 0 && len(out) >= filter.Limit {
			break
		}
	}
	return out, nil
}

func (h *History) ListIncomplete(_ context.Context) ([]fe.ExecutionRecord, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []fe.ExecutionRecord
	for _, id := range h.order {
		rec := h.executions[id]
		if rec.Status == fe.StatusPending || rec.Status == fe.StatusRunning {
			out = append(out, *rec)
		}
	}
	return out, nil
}

func (h *History) RecordStep(_ context.Context, rec fe.StepRecord) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, existing := range h.steps[rec.WorkflowID] {
		if existing.StepID == rec.StepID {
			return nil // idempotent: first write wins
		}
	}
	h.steps[rec.WorkflowID] = append(h.steps[rec.WorkflowID], rec)
	return nil
}

func (h *History) GetSteps(_ context.Context, workflowID string) ([]fe.StepRecord, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	steps := append([]fe.StepRecord(nil), h.steps[workflowID]...)
	sort.Slice(steps, func(i, j int) bool { return steps[i].StepID < steps[j].StepID })
	return steps, nil
}

func (h *History) UpsertSchedule(_ context.Context, rec fe.ScheduleRecord) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if existing, ok := h.schedules[rec.Name]; ok {
		// preserve firing progress across re-registration
		rec.LastFiredAt = existing.LastFiredAt
		if !existing.NextFireAt.IsZero() {
			rec.NextFireAt = existing.NextFireAt
		}
	}
	h.schedules[rec.Name] = rec
	return nil
}

func (h *History) ListSchedules(context.Context) ([]fe.ScheduleRecord, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]fe.ScheduleRecord, 0, len(h.schedules))
	for _, s := range h.schedules {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (h *History) UpdateScheduleFired(_ context.Context, name string, lastFired, nextFire time.Time) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	s, ok := h.schedules[name]
	if !ok {
		return fe.ErrNotFound
	}
	lf := lastFired
	s.LastFiredAt = &lf
	s.NextFireAt = nextFire
	h.schedules[name] = s
	return nil
}

func (h *History) InsertTimer(_ context.Context, rec fe.TimerRecord) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.timers[rec.ID] = rec
	return nil
}

func (h *History) GetTimer(_ context.Context, id string) (*fe.TimerRecord, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	t, ok := h.timers[id]
	if !ok {
		return nil, nil
	}
	return &t, nil
}

func (h *History) MarkTimerFired(_ context.Context, id string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	t, ok := h.timers[id]
	if !ok {
		return fe.ErrNotFound
	}
	t.Fired = true
	h.timers[id] = t
	return nil
}

func (h *History) Close() error { return nil }
