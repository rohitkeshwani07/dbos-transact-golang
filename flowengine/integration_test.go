package flowengine_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	fe "github.com/dbos-inc/dbos-transact-golang/flowengine"
	"github.com/dbos-inc/dbos-transact-golang/flowengine/internal/testinfra"
	"github.com/dbos-inc/dbos-transact-golang/flowengine/pghistory"
	"github.com/dbos-inc/dbos-transact-golang/flowengine/redisstore"
)

type realStores struct {
	state   *redisstore.Store
	history *pghistory.Store
}

func newRealStores(t *testing.T) realStores {
	t.Helper()
	ctx := context.Background()
	redisAddr := testinfra.StartRedis(t)
	pgDSN := testinfra.StartPostgres(t)

	state, err := redisstore.Connect(ctx, redisAddr, redisstore.Options{})
	if err != nil {
		t.Fatalf("redis connect: %v", err)
	}
	t.Cleanup(func() { _ = state.Close() })

	history, err := pghistory.Connect(ctx, pgDSN, pghistory.Options{})
	if err != nil {
		t.Fatalf("pg connect: %v", err)
	}
	t.Cleanup(func() { _ = history.Close() })

	return realStores{state: state, history: history}
}

// newRealEngine wires an engine to a real Redis (state) and a real Postgres
// (history), exercising the actual scalability design end to end.
func newRealEngine(t *testing.T) (*fe.Engine, realStores) {
	t.Helper()
	s := newRealStores(t)
	e, err := fe.NewEngine(fe.Config{
		State:        s.state,
		History:      s.history,
		Workers:      4,
		PollInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	if err := e.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return e, s
}

func TestIntegrationBasicWorkflow(t *testing.T) {
	e, _ := newRealEngine(t)
	ctx := context.Background()

	fe.RegisterWorkflow(e, "pipeline", func(w *fe.WorkflowContext, in int) (int, error) {
		a, err := fe.RunStep(w, "double", func(context.Context) (int, error) { return in * 2, nil })
		if err != nil {
			return 0, err
		}
		return fe.RunStep(w, "plus10", func(context.Context) (int, error) { return a + 10, nil })
	})

	if err := e.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer e.Shutdown()

	id, err := e.Enqueue(ctx, "pipeline", 5)
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	got, err := fe.AwaitResult[int](ctx, e, id)
	if err != nil {
		t.Fatalf("Await: %v", err)
	}
	if got != 20 {
		t.Fatalf("got %d, want 20", got)
	}
}

// TestIntegrationDurableMemoization proves that a step whose result is already
// checkpointed in Postgres is NOT re-executed: on resume the engine returns the
// stored value. This is the crash-recovery guarantee — a workflow re-enqueued
// after a worker died does not repeat side effects it already committed.
func TestIntegrationDurableMemoization(t *testing.T) {
	e, s := newRealEngine(t)
	ctx := context.Background()

	const id = "resumed-wf"
	// Simulate a prior partial run: execution exists (RUNNING) and step 0 was
	// durably recorded in Postgres before the "crash".
	now := time.Now()
	// Attempts is 1 so StartExecution's increment (→2) marks this a resume,
	// causing prior step results to be loaded.
	if _, err := s.history.InsertExecution(ctx, fe.ExecutionRecord{
		ID: id, Name: "resumable", Status: fe.StatusRunning, Input: []byte("null"),
		CreatedAt: now, StartedAt: &now, Attempts: 1,
	}); err != nil {
		t.Fatalf("InsertExecution: %v", err)
	}
	if err := s.history.RecordStep(ctx, fe.StepRecord{
		WorkflowID: id, StepID: 0, Name: "side-effect", Output: []byte(`"already-done"`),
		StartedAt: now, CompletedAt: now,
	}); err != nil {
		t.Fatalf("RecordStep: %v", err)
	}

	var sideEffects int32
	fe.RegisterWorkflow(e, "resumable", func(w *fe.WorkflowContext, _ any) (string, error) {
		first, err := fe.RunStep(w, "side-effect", func(context.Context) (string, error) {
			atomic.AddInt32(&sideEffects, 1) // must NOT run on resume
			return "fresh", nil
		})
		if err != nil {
			return "", err
		}
		second, err := fe.RunStep(w, "finish", func(context.Context) (string, error) {
			return first + "+finished", nil
		})
		if err != nil {
			return "", err
		}
		return second, nil
	})

	if err := e.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer e.Shutdown()

	// Recovery (run by Start) re-enqueues the RUNNING execution.
	got, err := fe.AwaitResult[string](ctx, e, id)
	if err != nil {
		t.Fatalf("Await: %v", err)
	}
	if got != "already-done+finished" {
		t.Fatalf("got %q, want %q (memoized step not used)", got, "already-done+finished")
	}
	if n := atomic.LoadInt32(&sideEffects); n != 0 {
		t.Fatalf("side-effect step ran %d times on resume, want 0", n)
	}
}

func TestIntegrationConcurrentOnce(t *testing.T) {
	e, _ := newRealEngine(t)
	ctx := context.Background()

	var total int32
	fe.RegisterWorkflow(e, "counter", func(w *fe.WorkflowContext, _ int) (int, error) {
		return fe.RunStep(w, "bump", func(context.Context) (int, error) {
			atomic.AddInt32(&total, 1)
			return 1, nil
		})
	})
	if err := e.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer e.Shutdown()

	const n = 30
	ids := make([]string, n)
	for i := 0; i < n; i++ {
		id, err := e.Enqueue(ctx, "counter", i)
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
	if got := atomic.LoadInt32(&total); got != n {
		t.Fatalf("executed %d, want %d exactly-once", got, n)
	}
}
