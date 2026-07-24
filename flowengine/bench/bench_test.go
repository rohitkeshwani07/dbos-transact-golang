// Package bench_test benchmarks the new Redis+Postgres flowengine against the
// original Postgres-only DBOS engine, using REAL backing stores (a throwaway
// Docker Postgres and a local redis-server subprocess), not mocks.
//
// Both engines run the same workload: a durable workflow with two checkpointed
// steps. Each engine gets its own fresh Postgres container (same image, same
// host, run sequentially) so the comparison is apples-to-apples.
//
// Run with:
//
//	go test ./flowengine/bench/ -bench=. -benchmem -run='^$' -benchtime=200x
package bench_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
	fe "github.com/dbos-inc/dbos-transact-golang/flowengine"
	"github.com/dbos-inc/dbos-transact-golang/flowengine/internal/testinfra"
	"github.com/dbos-inc/dbos-transact-golang/flowengine/pghistory"
	"github.com/dbos-inc/dbos-transact-golang/flowengine/redisstore"
	goredis "github.com/redis/go-redis/v9"
)

var quietLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

type nopRedisLogger struct{}

func (nopRedisLogger) Printf(context.Context, string, ...any) {}

func init() { goredis.SetLogger(nopRedisLogger{}) }

var schemaCounter atomic.Int64

func uniqueSchema(prefix string) string {
	return fmt.Sprintf("%s_%d", prefix, schemaCounter.Add(1))
}

// --- Workloads: two checkpointed steps, no external side effects. ---

func flowengineWorkflow(w *fe.WorkflowContext, in int) (int, error) {
	a, err := fe.RunStep(w, "double", func(context.Context) (int, error) { return in * 2, nil })
	if err != nil {
		return 0, err
	}
	return fe.RunStep(w, "plus10", func(context.Context) (int, error) { return a + 10, nil })
}

func dbosWorkflow(ctx dbos.Context, in int) (int, error) {
	a, err := dbos.RunAsStep(ctx, func(context.Context) (int, error) { return in * 2, nil })
	if err != nil {
		return 0, err
	}
	return dbos.RunAsStep(ctx, func(context.Context) (int, error) { return a + 10, nil })
}

// --- Setup helpers. ---

func setupFlowengine(b *testing.B, workers int) (*fe.Engine, func()) {
	b.Helper()
	ctx := context.Background()
	redisAddr := testinfra.StartRedis(b)
	pgDSN := testinfra.StartPostgres(b)

	state, err := redisstore.Connect(ctx, redisAddr, redisstore.Options{
		Namespace: uniqueSchema("fe"),
		// Blocking pops hold a connection each: size the pool for every worker
		// plus concurrent Await callers, with slack for non-blocking ops.
		PoolSize: workers*2 + 128,
	})
	if err != nil {
		b.Fatalf("redis connect: %v", err)
	}
	history, err := pghistory.Connect(ctx, pgDSN, pghistory.Options{Schema: uniqueSchema("flowengine")})
	if err != nil {
		b.Fatalf("pg connect: %v", err)
	}
	e, err := fe.NewEngine(fe.Config{
		State:        state,
		History:      history,
		Workers:      workers,
		PollInterval: time.Millisecond,
		Logger:       quietLogger,
	})
	if err != nil {
		b.Fatalf("NewEngine: %v", err)
	}
	if err := e.Migrate(ctx); err != nil {
		b.Fatalf("Migrate: %v", err)
	}
	fe.RegisterWorkflow(e, "bench", flowengineWorkflow)
	if err := e.Start(ctx); err != nil {
		b.Fatalf("Start: %v", err)
	}
	return e, func() {
		e.Shutdown()
		_ = state.Close()
		_ = history.Close()
	}
}

func setupDBOS(b *testing.B) (dbos.Context, func()) {
	b.Helper()
	pgDSN := testinfra.StartPostgres(b)
	dctx, err := dbos.NewContext(context.Background(), dbos.Config{
		AppName:        "bench",
		DatabaseURL:    pgDSN,
		DatabaseSchema: uniqueSchema("dbos"),
		Logger:         quietLogger,
	})
	if err != nil {
		b.Fatalf("NewContext: %v", err)
	}
	dbos.RegisterWorkflow(dctx, dbosWorkflow)
	if err := dbos.Launch(dctx); err != nil {
		b.Fatalf("Launch: %v", err)
	}
	return dctx, func() { _ = dbos.Shutdown(dctx, 5*time.Second) }
}

// --- Serial (per-workflow latency). ---

func BenchmarkFlowengineSerial(b *testing.B) {
	e, cleanup := setupFlowengine(b, 4)
	defer cleanup()
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id, err := e.Enqueue(ctx, "bench", i)
		if err != nil {
			b.Fatalf("Enqueue: %v", err)
		}
		if _, err := fe.AwaitResult[int](ctx, e, id); err != nil {
			b.Fatalf("Await: %v", err)
		}
	}
}

func BenchmarkDBOSSerial(b *testing.B) {
	dctx, cleanup := setupDBOS(b)
	defer cleanup()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		h, err := dbos.RunWorkflow(dctx, dbosWorkflow, i)
		if err != nil {
			b.Fatalf("RunWorkflow: %v", err)
		}
		if _, err := h.GetResult(); err != nil {
			b.Fatalf("GetResult: %v", err)
		}
	}
}

// --- Parallel (aggregate throughput under concurrency). ---

func BenchmarkFlowengineParallel(b *testing.B) {
	e, cleanup := setupFlowengine(b, 32)
	defer cleanup()
	ctx := context.Background()

	b.ReportAllocs()
	b.SetParallelism(16)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			id, err := e.Enqueue(ctx, "bench", i)
			if err != nil {
				b.Fatalf("Enqueue: %v", err)
			}
			if _, err := fe.AwaitResult[int](ctx, e, id); err != nil {
				b.Fatalf("Await: %v", err)
			}
			i++
		}
	})
}

func BenchmarkDBOSParallel(b *testing.B) {
	dctx, cleanup := setupDBOS(b)
	defer cleanup()

	b.ReportAllocs()
	b.SetParallelism(16)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			h, err := dbos.RunWorkflow(dctx, dbosWorkflow, i)
			if err != nil {
				b.Fatalf("RunWorkflow: %v", err)
			}
			if _, err := h.GetResult(); err != nil {
				b.Fatalf("GetResult: %v", err)
			}
			i++
		}
	})
}
