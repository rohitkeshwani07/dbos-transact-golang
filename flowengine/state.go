package flowengine

import (
	"context"
	"errors"
	"time"
)

// ErrQueueEmpty is returned by StateStore.Dequeue when no work becomes
// available before the timeout elapses.
var ErrQueueEmpty = errors.New("flowengine: queue empty")

// StepResult is the cached outcome of a checkpointed step held in the
// StateStore for fast in-flight memoization.
type StepResult struct {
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

	// SignalCompletion wakes any goroutine blocked in WaitCompletion for the
	// workflow. It is called once the workflow reaches a terminal state.
	SignalCompletion(ctx context.Context, workflowID string) error
	// WaitCompletion blocks until the workflow is signaled complete or timeout
	// elapses, returning ErrQueueEmpty on timeout. This lets Await observe
	// completion event-driven instead of polling the durable history.
	WaitCompletion(ctx context.Context, workflowID string, timeout time.Duration) error

	// CacheStep/GetCachedStep provide the fast path for step memoization. The
	// HistoryStore remains the durable source of truth.
	CacheStep(ctx context.Context, workflowID string, stepID int, result StepResult) error
	GetCachedStep(ctx context.Context, workflowID string, stepID int) (StepResult, bool, error)

	Close() error
}
