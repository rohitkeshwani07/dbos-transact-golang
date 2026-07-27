package redisstore_test

import (
	"context"
	"testing"
	"time"

	fe "github.com/dbos-inc/dbos-transact-golang/flowengine"
	"github.com/dbos-inc/dbos-transact-golang/flowengine/internal/testinfra"
	"github.com/dbos-inc/dbos-transact-golang/flowengine/redisstore"
)

func newStore(t *testing.T) *redisstore.Store {
	t.Helper()
	addr := testinfra.StartRedis(t)
	s, err := redisstore.Connect(context.Background(), addr, redisstore.Options{Namespace: "test"})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestExecutionLifecycle(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()

	if _, ok, err := s.GetExecution(ctx, "missing"); err != nil || ok {
		t.Fatalf("GetExecution missing = (%v, %v), want (false, nil)", ok, err)
	}

	// Put a pending record.
	if err := s.PutExecution(ctx, fe.ExecutionState{
		ID: "wf1", Name: "job", Queue: "q", Input: []byte(`42`), Status: fe.StatusPending,
	}); err != nil {
		t.Fatalf("PutExecution: %v", err)
	}
	got, ok, err := s.GetExecution(ctx, "wf1")
	if err != nil || !ok {
		t.Fatalf("GetExecution = (%v, %v)", ok, err)
	}
	if got.Name != "job" || got.Status != fe.StatusPending || string(got.Input) != "42" {
		t.Fatalf("GetExecution record = %+v", got)
	}

	// Claim it: RUNNING, attempts incremented, record returned.
	claimed, err := s.ClaimExecution(ctx, "wf1")
	if err != nil || claimed == nil {
		t.Fatalf("ClaimExecution = (%+v, %v)", claimed, err)
	}
	if claimed.Status != fe.StatusRunning || claimed.Attempts != 1 || string(claimed.Input) != "42" {
		t.Fatalf("claimed = %+v", claimed)
	}
	// A second claim increments again (resume).
	claimed2, err := s.ClaimExecution(ctx, "wf1")
	if err != nil || claimed2 == nil || claimed2.Attempts != 2 {
		t.Fatalf("second claim = (%+v, %v)", claimed2, err)
	}

	// Finalize: terminal, and a claim afterwards returns nil.
	if err := s.FinalizeExecution(ctx, "wf1", fe.StatusCompleted, []byte(`"done"`), ""); err != nil {
		t.Fatalf("FinalizeExecution: %v", err)
	}
	if again, err := s.ClaimExecution(ctx, "wf1"); err != nil || again != nil {
		t.Fatalf("claim after finalize = (%+v, %v), want nil", again, err)
	}
	final, _, err := s.GetExecution(ctx, "wf1")
	if err != nil || final.Status != fe.StatusCompleted || string(final.Output) != `"done"` {
		t.Fatalf("final record = (%+v, %v)", final, err)
	}
}

func TestListIncomplete(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()

	_ = s.PutExecution(ctx, fe.ExecutionState{ID: "a", Status: fe.StatusPending})
	_ = s.PutExecution(ctx, fe.ExecutionState{ID: "b", Status: fe.StatusRunning})
	_ = s.PutExecution(ctx, fe.ExecutionState{ID: "c", Status: fe.StatusCompleted})

	ids, err := s.ListIncomplete(ctx)
	if err != nil {
		t.Fatalf("ListIncomplete: %v", err)
	}
	set := map[string]bool{}
	for _, id := range ids {
		set[id] = true
	}
	if !set["a"] || !set["b"] || set["c"] {
		t.Fatalf("ListIncomplete = %v, want {a,b} not c", ids)
	}
}

func TestStepStore(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()

	if m, err := s.GetSteps(ctx, "wf"); err != nil || len(m) != 0 {
		t.Fatalf("GetSteps empty = (%v, %v)", m, err)
	}
	if err := s.RecordStep(ctx, "wf", 0, fe.StepResult{Output: []byte(`"a"`)}); err != nil {
		t.Fatalf("RecordStep: %v", err)
	}
	if err := s.RecordStep(ctx, "wf", 1, fe.StepResult{Error: "boom"}); err != nil {
		t.Fatalf("RecordStep: %v", err)
	}
	// First write wins.
	if err := s.RecordStep(ctx, "wf", 0, fe.StepResult{Output: []byte(`"changed"`)}); err != nil {
		t.Fatalf("RecordStep: %v", err)
	}
	m, err := s.GetSteps(ctx, "wf")
	if err != nil {
		t.Fatalf("GetSteps: %v", err)
	}
	if len(m) != 2 || string(m[0].Output) != `"a"` || m[1].Error != "boom" {
		t.Fatalf("GetSteps = %+v", m)
	}
}

func TestQueueFIFO(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()

	for _, id := range []string{"a", "b", "c"} {
		if err := s.Enqueue(ctx, "q", id); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
	}
	for _, want := range []string{"a", "b", "c"} {
		got, err := s.Dequeue(ctx, "q", time.Second)
		if err != nil {
			t.Fatalf("Dequeue: %v", err)
		}
		if got != want {
			t.Fatalf("Dequeue = %q, want %q", got, want)
		}
	}
	if _, err := s.Dequeue(ctx, "q", 100*time.Millisecond); err != fe.ErrQueueEmpty {
		t.Fatalf("Dequeue empty = %v, want ErrQueueEmpty", err)
	}
}

func TestLockExclusion(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()

	ok, err := s.AcquireLock(ctx, "wf", time.Minute)
	if err != nil || !ok {
		t.Fatalf("first AcquireLock = (%v, %v), want (true, nil)", ok, err)
	}
	ok, err = s.AcquireLock(ctx, "wf", time.Minute)
	if err != nil || ok {
		t.Fatalf("second AcquireLock = (%v, %v), want (false, nil)", ok, err)
	}
	if err := s.ReleaseLock(ctx, "wf"); err != nil {
		t.Fatalf("ReleaseLock: %v", err)
	}
	ok, err = s.AcquireLock(ctx, "wf", time.Minute)
	if err != nil || !ok {
		t.Fatalf("AcquireLock after release = (%v, %v), want (true, nil)", ok, err)
	}
}

func TestLockTTLExpiry(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()

	ok, err := s.AcquireLock(ctx, "ttl", 300*time.Millisecond)
	if err != nil || !ok {
		t.Fatalf("AcquireLock: (%v, %v)", ok, err)
	}
	time.Sleep(500 * time.Millisecond)
	ok, err = s.AcquireLock(ctx, "ttl", time.Minute)
	if err != nil || !ok {
		t.Fatalf("AcquireLock after TTL = (%v, %v), want reacquired", ok, err)
	}
}

func TestCompletionSignal(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()

	// FinalizeExecution delivers the terminal result to a waiter. Put the record
	// first so finalize has something to update.
	_ = s.PutExecution(ctx, fe.ExecutionState{ID: "wf-early", Status: fe.StatusRunning})

	// Signal-before-wait: the token lingers so a late waiter still observes it.
	if err := s.FinalizeExecution(ctx, "wf-early", fe.StatusCompleted, []byte(`{"x":1}`), ""); err != nil {
		t.Fatalf("FinalizeExecution: %v", err)
	}
	got, err := s.WaitCompletion(ctx, "wf-early", time.Second)
	if err != nil {
		t.Fatalf("WaitCompletion after early signal: %v", err)
	}
	if got == nil || got.Status != fe.StatusCompleted || string(got.Output) != `{"x":1}` {
		t.Fatalf("WaitCompletion payload = %+v", got)
	}

	// Wait-then-signal: a blocked waiter is woken by a concurrent signal.
	type result struct {
		res *fe.CompletionResult
		err error
	}
	done := make(chan result, 1)
	go func() {
		r, err := s.WaitCompletion(ctx, "wf-late", 5*time.Second)
		done <- result{r, err}
	}()
	time.Sleep(100 * time.Millisecond)
	if err := s.FinalizeExecution(ctx, "wf-late", fe.StatusError, nil, "boom"); err != nil {
		t.Fatalf("FinalizeExecution: %v", err)
	}
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("WaitCompletion woke with error: %v", r.err)
		}
		if r.res == nil || r.res.Status != fe.StatusError || r.res.Error != "boom" {
			t.Fatalf("WaitCompletion payload = %+v", r.res)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("WaitCompletion did not wake on signal")
	}

	// Timeout when no signal arrives.
	if _, err := s.WaitCompletion(ctx, "wf-never", 500*time.Millisecond); err != fe.ErrQueueEmpty {
		t.Fatalf("WaitCompletion timeout = %v, want ErrQueueEmpty", err)
	}
}
