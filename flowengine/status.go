// Package flowengine is a durable workflow engine for Go that separates
// concerns across two datastores for scalability:
//
//   - A StateStore (backed by Redis) holds the hot, current state of the
//     system: workflow status, the pending-work queue, and short-lived
//     execution locks.
//   - A HistoryStore (backed by Postgres) holds durable execution
//     information: workflow executions (started/completed), step results,
//     schedules and timers.
//
// This split lets the fast-changing coordination state live in a low-latency
// in-memory store while the durable record of truth lives in a transactional
// database, which is a better fit for horizontally scaling workers than
// storing everything in a single relational system database.
package flowengine

// WorkflowStatus is the lifecycle state of a workflow execution.
type WorkflowStatus string

const (
	// StatusPending means the workflow has been enqueued but not yet started.
	StatusPending WorkflowStatus = "PENDING"
	// StatusRunning means a worker has started executing the workflow.
	StatusRunning WorkflowStatus = "RUNNING"
	// StatusCompleted means the workflow finished successfully.
	StatusCompleted WorkflowStatus = "COMPLETED"
	// StatusError means the workflow finished with an error.
	StatusError WorkflowStatus = "ERROR"
	// StatusCancelled means the workflow was cancelled before completion.
	StatusCancelled WorkflowStatus = "CANCELLED"
)

// Terminal reports whether the status is a final state.
func (s WorkflowStatus) Terminal() bool {
	return s == StatusCompleted || s == StatusError || s == StatusCancelled
}
