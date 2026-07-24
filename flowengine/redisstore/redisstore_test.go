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

func TestStatusRoundTrip(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()

	if _, ok, err := s.GetStatus(ctx, "missing"); err != nil || ok {
		t.Fatalf("GetStatus missing = (%v, %v), want (false, nil)", ok, err)
	}
	if err := s.SetStatus(ctx, "wf1", fe.StatusRunning); err != nil {
		t.Fatalf("SetStatus: %v", err)
	}
	got, ok, err := s.GetStatus(ctx, "wf1")
	if err != nil || !ok || got != fe.StatusRunning {
		t.Fatalf("GetStatus = (%v, %v, %v)", got, ok, err)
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

func TestStepCache(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()

	if _, ok, err := s.GetCachedStep(ctx, "wf", 0); err != nil || ok {
		t.Fatalf("GetCachedStep miss = (%v, %v)", ok, err)
	}
	want := fe.StepResult{Output: []byte(`{"x":1}`), Error: ""}
	if err := s.CacheStep(ctx, "wf", 0, want); err != nil {
		t.Fatalf("CacheStep: %v", err)
	}
	got, ok, err := s.GetCachedStep(ctx, "wf", 0)
	if err != nil || !ok {
		t.Fatalf("GetCachedStep hit = (%v, %v)", ok, err)
	}
	if string(got.Output) != string(want.Output) {
		t.Fatalf("cached output = %s, want %s", got.Output, want.Output)
	}
}
