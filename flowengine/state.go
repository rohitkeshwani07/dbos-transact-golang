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

// ExecutionState is the hot, authoritative record of a workflow held in the
// StateStore (Redis). It carries everything a worker needs to run the workflow
// without touching the durable history: identity, input, live status, and
// attempt count. The HistoryStore (Postgres) receives the same information
// asynchronously as a durable mirror.
type ExecutionState struct {
	ID       string
	Name     string
	Queue    string
	Input    []byte
	Status   WorkflowStatus
	Attempts int
	Output   []byte
	Error    string
}

// StateStore is the hot, current-state backend and the hot-path source of
// truth. The reference implementation is Redis. It holds the pending-work
// queue, execution locks, the live execution record and its step checkpoints,
// and the completion signal — everything needed to run and observe a workflow
// at low latency. The HistoryStore is written behind it as a durable mirror.
type StateStore interface {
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

	// PutExecution stores a new hot execution record (used at enqueue time).
	PutExecution(ctx context.Context, state ExecutionState) error
	// GetExecution returns the hot execution record, or ok=false if absent.
	GetExecution(ctx context.Context, workflowID string) (*ExecutionState, bool, error)
	// ClaimExecution marks a non-terminal execution RUNNING, increments its
	// attempt count, and returns the updated record. It returns nil if the
	// record is absent or already terminal (nothing to run). Callers hold the
	// execution lock, so this need not be atomic against other claimers.
	ClaimExecution(ctx context.Context, workflowID string) (*ExecutionState, error)
	// FinalizeExecution writes the terminal outcome to the hot record and, in
	// the same step, delivers it to any waiter (see WaitCompletion).
	FinalizeExecution(ctx context.Context, workflowID string, status WorkflowStatus, output []byte, errStr string) error
	// ListIncomplete returns the IDs of hot records that are not terminal, used
	// to re-enqueue orphaned work on recovery.
	ListIncomplete(ctx context.Context) ([]string, error)

	// RecordStep checkpoints a step result. GetSteps returns all recorded steps
	// for a workflow, keyed by step ID, for memoized resume.
	RecordStep(ctx context.Context, workflowID string, stepID int, result StepResult) error
	GetSteps(ctx context.Context, workflowID string) (map[int]StepResult, error)

	// WaitCompletion blocks until the workflow's result is signaled (by
	// FinalizeExecution) or timeout elapses, returning (nil, ErrQueueEmpty) on
	// timeout. This lets Await observe completion event-driven, without reading
	// the durable history.
	WaitCompletion(ctx context.Context, workflowID string, timeout time.Duration) (*CompletionResult, error)

	Close() error
}
