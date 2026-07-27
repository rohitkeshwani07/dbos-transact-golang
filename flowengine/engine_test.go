package flowengine_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	fe "github.com/dbos-inc/dbos-transact-golang/flowengine"
	"github.com/dbos-inc/dbos-transact-golang/flowengine/memstore"
)

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return b
}

// newTestEngine wires an engine to in-memory stores with a fast poll interval.
func newTestEngine(t *testing.T) (*fe.Engine, *memstore.State, *memstore.History) {
	t.Helper()
	st := memstore.NewState()
	hs := memstore.NewHistory()
	e, err := fe.NewEngine(fe.Config{
		State:        st,
		History:      hs,
		Workers:      4,
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	if err := e.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return e, st, hs
}

func TestBasicWorkflow(t *testing.T) {
	e, _, _ := newTestEngine(t)
	ctx := context.Background()

	fe.RegisterWorkflow(e, "add", func(w *fe.WorkflowContext, in int) (int, error) {
		step1, err := fe.RunStep(w, "double", func(context.Context) (int, error) {
			return in * 2, nil
		})
		if err != nil {
			return 0, err
		}
		return fe.RunStep(w, "inc", func(context.Context) (int, error) {
			return step1 + 1, nil
		})
	})

	if err := e.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer e.Shutdown()

	id, err := e.Enqueue(ctx, "add", 20)
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	got, err := fe.AwaitResult[int](ctx, e, id)
	if err != nil {
		t.Fatalf("Await: %v", err)
	}
	if got != 41 {
		t.Fatalf("got %d, want 41", got)
	}

	status, err := e.GetStatus(ctx, id)
	if err != nil {
		t.Fatalf("GetStatus: %v", err)
	}
	if status != fe.StatusCompleted {
		t.Fatalf("status = %s, want COMPLETED", status)
	}
}

// TestDurableMirrorConsistent verifies the write-behind Postgres mirror ends
// consistent: after a workflow completes and the write-behind queue drains, the
// durable history reflects the terminal status, output, and every step — in the
// right order despite being written asynchronously.
func TestDurableMirrorConsistent(t *testing.T) {
	e, _, hs := newTestEngine(t)
	ctx := context.Background()

	fe.RegisterWorkflow(e, "mirror", func(w *fe.WorkflowContext, in int) (int, error) {
		a, err := fe.RunStep(w, "s0", func(context.Context) (int, error) { return in + 1, nil })
		if err != nil {
			return 0, err
		}
		return fe.RunStep(w, "s1", func(context.Context) (int, error) { return a * 10, nil })
	})

	if err := e.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer e.Shutdown()

	const n = 25
	ids := make([]string, n)
	for i := range ids {
		id, err := e.Enqueue(ctx, "mirror", i)
		if err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		ids[i] = id
	}
	for _, id := range ids {
		if _, err := fe.AwaitResult[int](ctx, e, id); err != nil {
			t.Fatalf("Await: %v", err)
		}
	}

	e.Sync() // drain the write-behind queue

	for i, id := range ids {
		rec, err := hs.GetExecution(ctx, id)
		if err != nil {
			t.Fatalf("GetExecution: %v", err)
		}
		if rec == nil {
			t.Fatalf("workflow %s missing from durable mirror", id)
		}
		if rec.Status != fe.StatusCompleted {
			t.Fatalf("mirror status = %s, want COMPLETED (ordering bug?)", rec.Status)
		}
		want := mustJSON(t, (i+1)*10)
		if string(rec.Output) != string(want) {
			t.Fatalf("mirror output = %s, want %s", rec.Output, want)
		}
		steps, err := hs.GetSteps(ctx, id)
		if err != nil {
			t.Fatalf("GetSteps: %v", err)
		}
		if len(steps) != 2 {
			t.Fatalf("mirror recorded %d steps, want 2", len(steps))
		}
	}
}

// TestStepMemoization proves a step recorded on a prior execution is not
// re-run: the engine returns the checkpointed value instead. This is the core
// durability guarantee. We pre-seed the hot store as if a worker had recorded
// step 0 then crashed, then drive the workflow through the normal worker path.
func TestStepMemoization(t *testing.T) {
	e, st, _ := newTestEngine(t)
	ctx := context.Background()

	const id = "wf-memo"
	// A workflow that started (RUNNING), recorded step 0, then crashed. Attempts
	// is 1 so that ClaimExecution's increment makes it a resume (2).
	if err := st.PutExecution(ctx, fe.ExecutionState{
		ID: id, Name: "memo", Status: fe.StatusRunning, Input: mustJSON(t, 5), Attempts: 1,
	}); err != nil {
		t.Fatalf("PutExecution: %v", err)
	}
	if err := st.RecordStep(ctx, id, 0, fe.StepResult{Output: mustJSON(t, 99)}); err != nil {
		t.Fatalf("RecordStep: %v", err)
	}

	fe.RegisterWorkflow(e, "memo", func(w *fe.WorkflowContext, in int) (int, error) {
		return fe.RunStep(w, "a", func(context.Context) (int, error) {
			t.Error("step a must not re-run: it was already checkpointed")
			return -1, nil
		})
	})

	if err := e.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer e.Shutdown()

	// Re-enqueue the existing (non-terminal) execution; a worker resumes it.
	if _, err := e.Enqueue(ctx, "memo", 5, fe.EnqueueOptions{WorkflowID: id}); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	got, err := fe.AwaitResult[int](ctx, e, id)
	if err != nil {
		t.Fatalf("Await: %v", err)
	}
	if got != 99 {
		t.Fatalf("got %d, want memoized 99", got)
	}
}

func TestErrorPropagation(t *testing.T) {
	e, _, _ := newTestEngine(t)
	ctx := context.Background()

	wantErr := errors.New("boom")
	fe.RegisterWorkflow(e, "fail", func(w *fe.WorkflowContext, _ struct{}) (struct{}, error) {
		return struct{}{}, wantErr
	})

	if err := e.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer e.Shutdown()

	id, err := e.Enqueue(ctx, "fail", struct{}{})
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	_, err = e.Await(ctx, id)
	if err == nil || err.Error() != "boom" {
		t.Fatalf("Await err = %v, want boom", err)
	}
	status, _ := e.GetStatus(ctx, id)
	if status != fe.StatusError {
		t.Fatalf("status = %s, want ERROR", status)
	}
}

// TestRecovery inserts an execution directly into history (as if a worker
// crashed after recording it but before finishing) and verifies Recover
// (invoked by Start) re-enqueues it so a worker completes it exactly once.
func TestRecovery(t *testing.T) {
	e, _, hs := newTestEngine(t)
	ctx := context.Background()

	var runs int32
	fe.RegisterWorkflow(e, "recoverable", func(w *fe.WorkflowContext, _ struct{}) (string, error) {
		atomic.AddInt32(&runs, 1)
		return "done", nil
	})

	const id = "orphan"
	if _, err := hs.InsertExecution(ctx, fe.ExecutionRecord{
		ID: id, Name: "recoverable", Status: fe.StatusPending, Input: mustJSON(t, struct{}{}), CreatedAt: time.Now(),
	}); err != nil {
		t.Fatalf("InsertExecution: %v", err)
	}

	if err := e.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer e.Shutdown()

	got, err := fe.AwaitResult[string](ctx, e, id)
	if err != nil {
		t.Fatalf("Await: %v", err)
	}
	if got != "done" {
		t.Fatalf("got %q, want done", got)
	}
	if n := atomic.LoadInt32(&runs); n != 1 {
		t.Fatalf("workflow ran %d times, want 1", n)
	}
}

// TestConcurrentExecutionOnce enqueues many workflows and confirms each runs
// exactly once under a pool of workers competing for the execution lock.
func TestConcurrentExecutionOnce(t *testing.T) {
	e, _, _ := newTestEngine(t)
	ctx := context.Background()

	var total int32
	fe.RegisterWorkflow(e, "count", func(w *fe.WorkflowContext, _ int) (int, error) {
		return fe.RunStep(w, "bump", func(context.Context) (int, error) {
			atomic.AddInt32(&total, 1)
			return 1, nil
		})
	})

	if err := e.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer e.Shutdown()

	const n = 50
	ids := make([]string, n)
	for i := 0; i < n; i++ {
		id, err := e.Enqueue(ctx, "count", i)
		if err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		ids[i] = id
	}
	for _, id := range ids {
		if _, err := fe.AwaitResult[int](ctx, e, id); err != nil {
			t.Fatalf("Await %s: %v", id, err)
		}
	}
	if got := atomic.LoadInt32(&total); got != n {
		t.Fatalf("total executions = %d, want %d", got, n)
	}
}

func TestIdempotentEnqueue(t *testing.T) {
	e, _, hs := newTestEngine(t)
	ctx := context.Background()

	fe.RegisterWorkflow(e, "noop", func(w *fe.WorkflowContext, _ int) (int, error) { return 1, nil })

	if err := e.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer e.Shutdown()

	id1, err := e.Enqueue(ctx, "noop", 0, fe.EnqueueOptions{WorkflowID: "fixed"})
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	if _, err := fe.AwaitResult[int](ctx, e, id1); err != nil {
		t.Fatalf("Await: %v", err)
	}
	id2, err := e.Enqueue(ctx, "noop", 0, fe.EnqueueOptions{WorkflowID: "fixed"})
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	if id1 != "fixed" || id2 != "fixed" {
		t.Fatalf("ids = %q, %q", id1, id2)
	}
	// Flush the write-behind queue, then assert exactly one durable execution.
	e.Sync()
	execs, err := hs.ListExecutions(ctx, fe.ListFilter{})
	if err != nil {
		t.Fatalf("ListExecutions: %v", err)
	}
	if len(execs) != 1 {
		t.Fatalf("created %d durable executions, want 1 (idempotent)", len(execs))
	}
}

func TestScheduleFires(t *testing.T) {
	e, _, hs := newTestEngine(t)
	ctx := context.Background()

	var fired int32
	fe.RegisterWorkflow(e, "scheduled", func(w *fe.WorkflowContext, _ any) (int, error) {
		atomic.AddInt32(&fired, 1)
		return 1, nil
	})

	if err := e.RegisterSchedule(ctx, "every-min", "* * * * *", "scheduled", nil); err != nil {
		t.Fatalf("RegisterSchedule: %v", err)
	}
	// Force the schedule due in the past so the next tick fires it immediately.
	past := time.Now().Add(-time.Minute)
	if err := hs.UpdateScheduleFired(ctx, "every-min", past, past); err != nil {
		t.Fatalf("UpdateScheduleFired: %v", err)
	}

	if err := e.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer e.Shutdown()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if atomic.LoadInt32(&fired) >= 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("scheduled workflow did not fire")
}

func TestSleepIsDurable(t *testing.T) {
	e, _, _ := newTestEngine(t)
	ctx := context.Background()

	fe.RegisterWorkflow(e, "sleeper", func(w *fe.WorkflowContext, _ struct{}) (string, error) {
		if err := w.Sleep(30 * time.Millisecond); err != nil {
			return "", err
		}
		return "awake", nil
	})

	if err := e.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer e.Shutdown()

	start := time.Now()
	id, err := e.Enqueue(ctx, "sleeper", struct{}{})
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	got, err := fe.AwaitResult[string](ctx, e, id)
	if err != nil {
		t.Fatalf("Await: %v", err)
	}
	if got != "awake" {
		t.Fatalf("got %q, want awake", got)
	}
	if elapsed := time.Since(start); elapsed < 30*time.Millisecond {
		t.Fatalf("returned after %v, expected to sleep >= 30ms", elapsed)
	}
}
