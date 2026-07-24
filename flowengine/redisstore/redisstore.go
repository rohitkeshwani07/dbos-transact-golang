// Package redisstore implements the flowengine.StateStore interface on top of
// Redis. Redis holds the hot, current state of the engine: the pending-work
// queue (a Redis list consumed with a blocking pop), per-workflow execution
// locks (SET NX with a TTL), live workflow status, and a step-result cache.
package redisstore

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	fe "github.com/dbos-inc/dbos-transact-golang/flowengine"
	"github.com/redis/go-redis/v9"
)

// Store is a Redis-backed flowengine.StateStore.
type Store struct {
	rdb       *redis.Client
	namespace string
	ownsConn  bool
}

// Options configures a Store.
type Options struct {
	// Namespace prefixes every key. Defaults to "flowengine".
	Namespace string
	// PoolSize sets the Redis connection pool size for Connect. Blocking pops
	// (queue dequeue and completion waits) each hold a connection for their
	// full duration, so the pool must comfortably exceed the number of workers
	// plus concurrent Await callers. Defaults to go-redis's default when 0.
	PoolSize int
}

// New wraps an existing *redis.Client. The caller retains ownership of the
// client (Close is a no-op).
func New(rdb *redis.Client, opts Options) *Store {
	ns := opts.Namespace
	if ns == "" {
		ns = "flowengine"
	}
	return &Store{rdb: rdb, namespace: ns}
}

// Connect dials addr and returns a Store that owns the connection.
func Connect(ctx context.Context, addr string, opts Options) (*Store, error) {
	rdb := redis.NewClient(&redis.Options{Addr: addr, PoolSize: opts.PoolSize})
	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("redisstore: connecting to %s: %w", addr, err)
	}
	s := New(rdb, opts)
	s.ownsConn = true
	return s, nil
}

func (s *Store) statusKey(id string) string { return s.namespace + ":status:" + id }
func (s *Store) queueKey(q string) string   { return s.namespace + ":queue:" + q }
func (s *Store) lockKey(id string) string   { return s.namespace + ":lock:" + id }
func (s *Store) doneKey(id string) string   { return s.namespace + ":done:" + id }
func (s *Store) stepKey(id string, n int) string {
	return fmt.Sprintf("%s:step:%s:%d", s.namespace, id, n)
}

// completionTTL bounds how long a completion signal lingers for a late waiter
// before Redis reclaims it.
const completionTTL = 5 * time.Minute

// blockTimeout rounds a sub-second timeout up to one second, because Redis
// blocking pops have one-second granularity; passing less triggers a truncation
// warning and still blocks for a full second.
func blockTimeout(d time.Duration) time.Duration {
	if d > 0 && d < time.Second {
		return time.Second
	}
	return d
}

func (s *Store) SetStatus(ctx context.Context, workflowID string, status fe.WorkflowStatus) error {
	return s.rdb.Set(ctx, s.statusKey(workflowID), string(status), 0).Err()
}

func (s *Store) GetStatus(ctx context.Context, workflowID string) (fe.WorkflowStatus, bool, error) {
	v, err := s.rdb.Get(ctx, s.statusKey(workflowID)).Result()
	if err == redis.Nil {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return fe.WorkflowStatus(v), true, nil
}

func (s *Store) Enqueue(ctx context.Context, queue, workflowID string) error {
	return s.rdb.RPush(ctx, s.queueKey(queue), workflowID).Err()
}

func (s *Store) Dequeue(ctx context.Context, queue string, timeout time.Duration) (string, error) {
	res, err := s.rdb.BLPop(ctx, blockTimeout(timeout), s.queueKey(queue)).Result()
	if err == redis.Nil {
		return "", fe.ErrQueueEmpty
	}
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", err
	}
	// BLPOP returns [key, value].
	if len(res) != 2 {
		return "", fe.ErrQueueEmpty
	}
	return res[1], nil
}

func (s *Store) AcquireLock(ctx context.Context, workflowID string, ttl time.Duration) (bool, error) {
	return s.rdb.SetNX(ctx, s.lockKey(workflowID), "1", ttl).Result()
}

func (s *Store) ReleaseLock(ctx context.Context, workflowID string) error {
	return s.rdb.Del(ctx, s.lockKey(workflowID)).Err()
}

// SignalCompletion pushes a completion token that a waiter consumes via a
// blocking pop. The token carries a TTL so a signal with no waiter is reclaimed
// rather than leaked, while still being available to a waiter that arrives
// slightly late.
func (s *Store) SignalCompletion(ctx context.Context, workflowID string) error {
	key := s.doneKey(workflowID)
	pipe := s.rdb.TxPipeline()
	pipe.LPush(ctx, key, "1")
	pipe.Expire(ctx, key, completionTTL)
	_, err := pipe.Exec(ctx)
	return err
}

func (s *Store) WaitCompletion(ctx context.Context, workflowID string, timeout time.Duration) error {
	_, err := s.rdb.BLPop(ctx, blockTimeout(timeout), s.doneKey(workflowID)).Result()
	if err == redis.Nil {
		return fe.ErrQueueEmpty
	}
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	return nil
}

func (s *Store) CacheStep(ctx context.Context, workflowID string, stepID int, result fe.StepResult) error {
	encoded, err := json.Marshal(result)
	if err != nil {
		return err
	}
	return s.rdb.Set(ctx, s.stepKey(workflowID, stepID), encoded, 0).Err()
}

func (s *Store) GetCachedStep(ctx context.Context, workflowID string, stepID int) (fe.StepResult, bool, error) {
	v, err := s.rdb.Get(ctx, s.stepKey(workflowID, stepID)).Bytes()
	if err == redis.Nil {
		return fe.StepResult{}, false, nil
	}
	if err != nil {
		return fe.StepResult{}, false, err
	}
	var res fe.StepResult
	if err := json.Unmarshal(v, &res); err != nil {
		return fe.StepResult{}, false, err
	}
	return res, true, nil
}

// Flush removes every key under the store's namespace. Intended for tests.
func (s *Store) Flush(ctx context.Context) error {
	iter := s.rdb.Scan(ctx, 0, s.namespace+":*", 0).Iterator()
	var keys []string
	for iter.Next(ctx) {
		keys = append(keys, iter.Val())
	}
	if err := iter.Err(); err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}
	return s.rdb.Del(ctx, keys...).Err()
}

func (s *Store) Close() error {
	if s.ownsConn {
		return s.rdb.Close()
	}
	return nil
}
