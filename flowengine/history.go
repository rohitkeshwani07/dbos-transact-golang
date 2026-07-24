package flowengine

import (
	"context"
	"time"
)

// ExecutionRecord is the durable record of a single workflow execution stored
// in the HistoryStore (Postgres). It captures the full lifecycle timing and
// the serialized input/output/error.
type ExecutionRecord struct {
	ID          string
	Name        string
	Status      WorkflowStatus
	Queue       string
	Input       []byte
	Output      []byte
	Error       string
	Attempts    int
	CreatedAt   time.Time
	StartedAt   *time.Time
	CompletedAt *time.Time
}

// StepRecord is the durable record of a single checkpointed step within a
// workflow. Step results are the source of truth for deterministic recovery:
// on replay, a completed step returns its recorded result instead of running
// again.
type StepRecord struct {
	WorkflowID  string
	StepID      int
	Name        string
	Output      []byte
	Error       string
	StartedAt   time.Time
	CompletedAt time.Time
}

// ScheduleRecord describes a recurring workflow driven by a cron expression.
type ScheduleRecord struct {
	Name         string
	Cron         string
	WorkflowName string
	Input        []byte
	LastFiredAt  *time.Time
	NextFireAt   time.Time
}

// TimerRecord is a durable timer used to implement workflow sleeps and delays.
type TimerRecord struct {
	ID         string
	WorkflowID string
	FireAt     time.Time
	Fired      bool
}

// ListFilter narrows a ListExecutions query.
type ListFilter struct {
	Status WorkflowStatus // empty matches any status
	Name   string         // empty matches any name
	Limit  int            // 0 means no limit
}

// HistoryStore is the durable execution-history backend. The reference
// implementation is Postgres, but any store that satisfies this interface can
// be used (an in-memory implementation is provided for tests).
type HistoryStore interface {
	// Migrate creates the schema if it does not already exist.
	Migrate(ctx context.Context) error

	// Executions. InsertExecution reports whether a new row was inserted;
	// false means an execution with that ID already existed (idempotent enqueue).
	InsertExecution(ctx context.Context, rec ExecutionRecord) (bool, error)
	// StartExecution atomically claims an execution for running: it marks the
	// row RUNNING, bumps its attempt count, stamps started_at, and returns the
	// updated record in a single round trip. It returns nil if the execution
	// does not exist or is already terminal (nothing to run). The returned
	// Attempts value distinguishes a first attempt (1) from a resume (>1).
	StartExecution(ctx context.Context, id string, at time.Time) (*ExecutionRecord, error)
	CompleteExecution(ctx context.Context, id string, status WorkflowStatus, output []byte, errStr string, at time.Time) error
	GetExecution(ctx context.Context, id string) (*ExecutionRecord, error)
	ListExecutions(ctx context.Context, filter ListFilter) ([]ExecutionRecord, error)
	// ListIncomplete returns executions that are PENDING or RUNNING, used to
	// re-enqueue orphaned work during recovery.
	ListIncomplete(ctx context.Context) ([]ExecutionRecord, error)

	// Steps.
	RecordStep(ctx context.Context, rec StepRecord) error
	GetSteps(ctx context.Context, workflowID string) ([]StepRecord, error)

	// Schedules.
	UpsertSchedule(ctx context.Context, rec ScheduleRecord) error
	ListSchedules(ctx context.Context) ([]ScheduleRecord, error)
	UpdateScheduleFired(ctx context.Context, name string, lastFired, nextFire time.Time) error

	// Timers.
	InsertTimer(ctx context.Context, rec TimerRecord) error
	GetTimer(ctx context.Context, id string) (*TimerRecord, error)
	MarkTimerFired(ctx context.Context, id string) error

	Close() error
}
