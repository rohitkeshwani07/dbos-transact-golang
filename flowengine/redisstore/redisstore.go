// Package redisstore implements the flowengine.StateStore interface on top of
// Redis. Redis is the hot-path source of truth: the pending-work queue (a Redis
// list consumed with a blocking pop), per-workflow execution locks (SET NX with
// a TTL), the live execution record and its step checkpoints (Redis hashes),
// and the completion signal (a short-lived list token). Postgres receives the
// same data asynchronously as a durable mirror.
package redisstore

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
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

func (s *Store) queueKey(q string) string { return s.namespace + ":queue:" + q }
func (s *Store) lockKey(id string) string { return s.namespace + ":lock:" + id }
func (s *Store) doneKey(id string) string { return s.namespace + ":done:" + id }
func (s *Store) execKey(id string) string { return s.namespace + ":exec:" + id }
func (s *Store) stepKey(id string) string { return s.namespace + ":steps:" + id }

// completionTTL bounds how long a completion signal lingers for a late waiter
// before Redis reclaims it. recordTTL bounds how long hot execution/step records
// live after their last write, so completed workflows do not accumulate forever.
const (
	completionTTL = 5 * time.Minute
	recordTTL     = time.Hour
)

// blockTimeout rounds a sub-second timeout up to one second, because Redis
// blocking pops have one-second granularity; passing less triggers a truncation
// warning and still blocks for a full second.
func blockTimeout(d time.Duration) time.Duration {
	if d > 0 && d < time.Second {
		return time.Second
	}
	return d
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

func execFields(state fe.ExecutionState) []any {
	return []any{
		"name", state.Name,
		"queue", state.Queue,
		"input", state.Input,
		"status", string(state.Status),
		"attempts", state.Attempts,
		"output", state.Output,
		"error", state.Error,
	}
}

func (s *Store) PutExecution(ctx context.Context, state fe.ExecutionState) error {
	key := s.execKey(state.ID)
	pipe := s.rdb.TxPipeline()
	pipe.HSet(ctx, key, execFields(state)...)
	pipe.Expire(ctx, key, recordTTL)
	_, err := pipe.Exec(ctx)
	return err
}

func parseExecution(id string, m map[string]string) *fe.ExecutionState {
	attempts, _ := strconv.Atoi(m["attempts"])
	return &fe.ExecutionState{
		ID:       id,
		Name:     m["name"],
		Queue:    m["queue"],
		Input:    []byte(m["input"]),
		Status:   fe.WorkflowStatus(m["status"]),
		Attempts: attempts,
		Output:   []byte(m["output"]),
		Error:    m["error"],
	}
}

func (s *Store) GetExecution(ctx context.Context, workflowID string) (*fe.ExecutionState, bool, error) {
	m, err := s.rdb.HGetAll(ctx, s.execKey(workflowID)).Result()
	if err != nil {
		return nil, false, err
	}
	if len(m) == 0 {
		return nil, false, nil
	}
	return parseExecution(workflowID, m), true, nil
}

// claimScript atomically marks a non-terminal execution RUNNING, bumps its
// attempt count, refreshes its TTL, and returns the full record. It returns nil
// if the record is absent or already terminal — all in a single round trip.
var claimScript = redis.NewScript(`
local st = redis.call('HGET', KEYS[1], 'status')
if not st then return nil end
if st == 'COMPLETED' or st == 'ERROR' or st == 'CANCELLED' then return nil end
redis.call('HSET', KEYS[1], 'status', 'RUNNING')
redis.call('HINCRBY', KEYS[1], 'attempts', 1)
redis.call('EXPIRE', KEYS[1], ARGV[1])
return redis.call('HGETALL', KEYS[1])
`)

func (s *Store) ClaimExecution(ctx context.Context, workflowID string) (*fe.ExecutionState, error) {
	res, err := claimScript.Run(ctx, s.rdb, []string{s.execKey(workflowID)},
		int(recordTTL.Seconds())).Result()
	if err == redis.Nil || res == nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	pairs, ok := res.([]any)
	if !ok {
		return nil, fmt.Errorf("redisstore: unexpected claim result %T", res)
	}
	m := make(map[string]string, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		k, _ := pairs[i].(string)
		v, _ := pairs[i+1].(string)
		m[k] = v
	}
	return parseExecution(workflowID, m), nil
}

func (s *Store) FinalizeExecution(ctx context.Context, workflowID string, status fe.WorkflowStatus, output []byte, errStr string) error {
	payload, err := json.Marshal(fe.CompletionResult{Status: status, Output: output, Error: errStr})
	if err != nil {
		return err
	}
	execKey, doneKey := s.execKey(workflowID), s.doneKey(workflowID)
	pipe := s.rdb.TxPipeline()
	pipe.HSet(ctx, execKey, "status", string(status), "output", output, "error", errStr)
	pipe.Expire(ctx, execKey, recordTTL)
	pipe.LPush(ctx, doneKey, payload)
	pipe.Expire(ctx, doneKey, completionTTL)
	_, err = pipe.Exec(ctx)
	return err
}

func (s *Store) ListIncomplete(ctx context.Context) ([]string, error) {
	var out []string
	iter := s.rdb.Scan(ctx, 0, s.namespace+":exec:*", 256).Iterator()
	var keys []string
	for iter.Next(ctx) {
		keys = append(keys, iter.Val())
	}
	if err := iter.Err(); err != nil {
		return nil, err
	}
	prefix := s.namespace + ":exec:"
	for _, key := range keys {
		st, err := s.rdb.HGet(ctx, key, "status").Result()
		if err == redis.Nil {
			continue
		}
		if err != nil {
			return nil, err
		}
		if !fe.WorkflowStatus(st).Terminal() {
			out = append(out, key[len(prefix):])
		}
	}
	return out, nil
}

func (s *Store) RecordStep(ctx context.Context, workflowID string, stepID int, result fe.StepResult) error {
	payload, err := json.Marshal(result)
	if err != nil {
		return err
	}
	key := s.stepKey(workflowID)
	pipe := s.rdb.TxPipeline()
	pipe.HSetNX(ctx, key, strconv.Itoa(stepID), payload) // first write wins
	pipe.Expire(ctx, key, recordTTL)
	_, err = pipe.Exec(ctx)
	return err
}

func (s *Store) GetSteps(ctx context.Context, workflowID string) (map[int]fe.StepResult, error) {
	m, err := s.rdb.HGetAll(ctx, s.stepKey(workflowID)).Result()
	if err != nil {
		return nil, err
	}
	out := make(map[int]fe.StepResult, len(m))
	for field, raw := range m {
		id, err := strconv.Atoi(field)
		if err != nil {
			continue
		}
		var res fe.StepResult
		if err := json.Unmarshal([]byte(raw), &res); err != nil {
			return nil, err
		}
		out[id] = res
	}
	return out, nil
}

func (s *Store) WaitCompletion(ctx context.Context, workflowID string, timeout time.Duration) (*fe.CompletionResult, error) {
	res, err := s.rdb.BLPop(ctx, blockTimeout(timeout), s.doneKey(workflowID)).Result()
	if err == redis.Nil {
		return nil, fe.ErrQueueEmpty
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	if len(res) != 2 {
		return nil, fe.ErrQueueEmpty
	}
	var result fe.CompletionResult
	if err := json.Unmarshal([]byte(res[1]), &result); err != nil {
		return nil, err
	}
	return &result, nil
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
