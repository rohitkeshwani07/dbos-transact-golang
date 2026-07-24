package flowengine

import (
	"context"
	"errors"
	"time"
)

// ErrQueueEmpty is returned by StateStore.Dequeue when no work becomes
// available before the timeout elapses.
var ErrQueueEmpty = errors.New("flowengine: queue empty")

// StepResult is the outcome of a checkpointed step.
type StepResult struct {
	Output []byte
	Error  string
}

// CompletionResult is the terminal outcome of a workflow, delivered through the
// StateStore's completion signal so that Await can return without reading the
// durable history on the happy path.
type CompletionResult struct {
	Status WorkflowStatus
	Output []byte
	Error  string
}

// StateStore is the hot, current-state backend. The reference implementation
// is Redis. It holds coordination state that changes rapidly and does not need
// the transactional durability of the HistoryStore: the pending-work queue,
// per-workflow execution locks, live status, and a step-result cache.
type StateStore interface {
	// SetStatus/GetStatus expose the live workflow status.
	SetStatus(ctx context.Context, workflowID string, status WorkflowStatus) error
	GetStatus(ctx context.Context, workflowID string) (WorkflowStatus, bool, error)

	// Queue operations. Enqueue pushes a workflow ID onto a named queue.
	// Dequeue blocks up to timeout for an ID, returning ErrQueueEmpty on
	// timeout so workers can poll cooperatively.
	Enqueue(ctx context.Context, queue, workflowID string) error
	Dequeue(ctx context.Context, queue string, timeout time.Duration) (string, error)

	// AcquireLock grabs an exclusive, TTL-bounded lock for a workflow so that
	// at most one worker executes it at a time. It returns false if the lock
	// is already held.
	AcquireLock(ctx context.Context, workflowID string, ttl time.Duration) (bool, error)
	ReleaseLock(ctx context.Context, workflowID string) error

	// SignalCompletion delivers a workflow's terminal result to any goroutine
	// blocked in WaitCompletion. It is called once the workflow finishes.
	SignalCompletion(ctx context.Context, workflowID string, result CompletionResult) error
	// WaitCompletion blocks until the workflow's result is signaled or timeout
	// elapses, returning (nil, ErrQueueEmpty) on timeout. This lets Await
	// observe completion event-driven, without reading the durable history.
	WaitCompletion(ctx context.Context, workflowID string, timeout time.Duration) (*CompletionResult, error)

	Close() error
}
