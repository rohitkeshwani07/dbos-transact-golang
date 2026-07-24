// Package pghistory implements the flowengine.HistoryStore interface on top of
// Postgres. Postgres is the durable record of truth for execution history:
// workflow executions and their lifecycle timing, checkpointed step results,
// schedules, and timers. Redis holds fast-changing coordination state; Postgres
// holds everything that must survive a crash.
package pghistory

import (
	"context"
	"errors"
	"fmt"
	"time"

	fe "github.com/dbos-inc/dbos-transact-golang/flowengine"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Store is a Postgres-backed flowengine.HistoryStore.
type Store struct {
	pool     *pgxpool.Pool
	schema   string
	ownsPool bool
}

// Options configures a Store.
type Options struct {
	// Schema is the Postgres schema that holds the tables. Defaults to
	// "flowengine".
	Schema string
}

// New wraps an existing pool. The caller retains ownership (Close is a no-op).
func New(pool *pgxpool.Pool, opts Options) *Store {
	schema := opts.Schema
	if schema == "" {
		schema = "flowengine"
	}
	return &Store{pool: pool, schema: schema}
}

// Connect opens a pool to dsn and returns a Store that owns it.
func Connect(ctx context.Context, dsn string, opts Options) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("pghistory: connecting: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("pghistory: ping: %w", err)
	}
	s := New(pool, opts)
	s.ownsPool = true
	return s, nil
}

func (s *Store) Migrate(ctx context.Context) error {
	stmts := []string{
		fmt.Sprintf(`CREATE SCHEMA IF NOT EXISTS %s`, s.schema),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.executions (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL,
			status TEXT NOT NULL,
			queue TEXT NOT NULL DEFAULT '',
			input BYTEA,
			output BYTEA,
			error TEXT NOT NULL DEFAULT '',
			attempts INT NOT NULL DEFAULT 0,
			created_at TIMESTAMPTZ NOT NULL,
			started_at TIMESTAMPTZ,
			completed_at TIMESTAMPTZ
		)`, s.schema),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS executions_status_idx ON %s.executions (status)`, s.schema),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.steps (
			workflow_id TEXT NOT NULL,
			step_id INT NOT NULL,
			name TEXT NOT NULL,
			output BYTEA,
			error TEXT NOT NULL DEFAULT '',
			started_at TIMESTAMPTZ,
			completed_at TIMESTAMPTZ,
			PRIMARY KEY (workflow_id, step_id)
		)`, s.schema),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.schedules (
			name TEXT PRIMARY KEY,
			cron TEXT NOT NULL,
			workflow_name TEXT NOT NULL,
			input BYTEA,
			last_fired_at TIMESTAMPTZ,
			next_fire_at TIMESTAMPTZ NOT NULL
		)`, s.schema),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.timers (
			id TEXT PRIMARY KEY,
			workflow_id TEXT NOT NULL,
			fire_at TIMESTAMPTZ NOT NULL,
			fired BOOLEAN NOT NULL DEFAULT FALSE
		)`, s.schema),
	}
	for _, stmt := range stmts {
		if _, err := s.pool.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("pghistory: migrate: %w", err)
		}
	}
	return nil
}

func (s *Store) InsertExecution(ctx context.Context, rec fe.ExecutionRecord) (bool, error) {
	tag, err := s.pool.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s.executions (id, name, status, queue, input, attempts, created_at, started_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (id) DO NOTHING`, s.schema),
		rec.ID, rec.Name, string(rec.Status), rec.Queue, rec.Input, rec.Attempts, rec.CreatedAt, rec.StartedAt)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func (s *Store) StartExecution(ctx context.Context, id string, at time.Time) (*fe.ExecutionRecord, error) {
	row := s.pool.QueryRow(ctx, fmt.Sprintf(`
		UPDATE %s.executions
		SET status = $2,
		    attempts = attempts + 1,
		    started_at = COALESCE(started_at, $3)
		WHERE id = $1 AND status NOT IN ($4, $5, $6)
		RETURNING %s`, s.schema, executionCols),
		id, string(fe.StatusRunning), at,
		string(fe.StatusCompleted), string(fe.StatusError), string(fe.StatusCancelled))
	rec, err := scanExecution(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil // missing or already terminal
	}
	if err != nil {
		return nil, err
	}
	return rec, nil
}

func (s *Store) CompleteExecution(ctx context.Context, id string, status fe.WorkflowStatus, output []byte, errStr string, at time.Time) error {
	_, err := s.pool.Exec(ctx, fmt.Sprintf(`
		UPDATE %s.executions
		SET status = $2, output = $3, error = $4, completed_at = $5
		WHERE id = $1`, s.schema),
		id, string(status), output, errStr, at)
	return err
}

func scanExecution(row pgx.Row) (*fe.ExecutionRecord, error) {
	var (
		rec    fe.ExecutionRecord
		status string
	)
	err := row.Scan(&rec.ID, &rec.Name, &status, &rec.Queue, &rec.Input, &rec.Output,
		&rec.Error, &rec.Attempts, &rec.CreatedAt, &rec.StartedAt, &rec.CompletedAt)
	if err != nil {
		return nil, err
	}
	rec.Status = fe.WorkflowStatus(status)
	return &rec, nil
}

const executionCols = `id, name, status, queue, input, output, error, attempts, created_at, started_at, completed_at`

func (s *Store) GetExecution(ctx context.Context, id string) (*fe.ExecutionRecord, error) {
	row := s.pool.QueryRow(ctx, fmt.Sprintf(
		`SELECT %s FROM %s.executions WHERE id = $1`, executionCols, s.schema), id)
	rec, err := scanExecution(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return rec, nil
}

func (s *Store) queryExecutions(ctx context.Context, sql string, args ...any) ([]fe.ExecutionRecord, error) {
	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []fe.ExecutionRecord
	for rows.Next() {
		rec, err := scanExecution(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *rec)
	}
	return out, rows.Err()
}

func (s *Store) ListExecutions(ctx context.Context, filter fe.ListFilter) ([]fe.ExecutionRecord, error) {
	sql := fmt.Sprintf(`SELECT %s FROM %s.executions WHERE 1=1`, executionCols, s.schema)
	var args []any
	if filter.Status != "" {
		args = append(args, string(filter.Status))
		sql += fmt.Sprintf(" AND status = $%d", len(args))
	}
	if filter.Name != "" {
		args = append(args, filter.Name)
		sql += fmt.Sprintf(" AND name = $%d", len(args))
	}
	sql += " ORDER BY created_at ASC"
	if filter.Limit > 0 {
		args = append(args, filter.Limit)
		sql += fmt.Sprintf(" LIMIT $%d", len(args))
	}
	return s.queryExecutions(ctx, sql, args...)
}

func (s *Store) ListIncomplete(ctx context.Context) ([]fe.ExecutionRecord, error) {
	return s.queryExecutions(ctx, fmt.Sprintf(
		`SELECT %s FROM %s.executions WHERE status IN ($1, $2) ORDER BY created_at ASC`,
		executionCols, s.schema), string(fe.StatusPending), string(fe.StatusRunning))
}

func (s *Store) RecordStep(ctx context.Context, rec fe.StepRecord) error {
	_, err := s.pool.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s.steps (workflow_id, step_id, name, output, error, started_at, completed_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (workflow_id, step_id) DO NOTHING`, s.schema),
		rec.WorkflowID, rec.StepID, rec.Name, rec.Output, rec.Error, rec.StartedAt, rec.CompletedAt)
	return err
}

func (s *Store) GetSteps(ctx context.Context, workflowID string) ([]fe.StepRecord, error) {
	rows, err := s.pool.Query(ctx, fmt.Sprintf(`
		SELECT workflow_id, step_id, name, output, error, started_at, completed_at
		FROM %s.steps WHERE workflow_id = $1 ORDER BY step_id ASC`, s.schema), workflowID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []fe.StepRecord
	for rows.Next() {
		var (
			rec                fe.StepRecord
			started, completed *time.Time
		)
		if err := rows.Scan(&rec.WorkflowID, &rec.StepID, &rec.Name, &rec.Output, &rec.Error, &started, &completed); err != nil {
			return nil, err
		}
		if started != nil {
			rec.StartedAt = *started
		}
		if completed != nil {
			rec.CompletedAt = *completed
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

func (s *Store) UpsertSchedule(ctx context.Context, rec fe.ScheduleRecord) error {
	_, err := s.pool.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s.schedules (name, cron, workflow_name, input, next_fire_at)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (name) DO UPDATE
		SET cron = EXCLUDED.cron,
		    workflow_name = EXCLUDED.workflow_name,
		    input = EXCLUDED.input`, s.schema),
		rec.Name, rec.Cron, rec.WorkflowName, rec.Input, rec.NextFireAt)
	return err
}

func (s *Store) ListSchedules(ctx context.Context) ([]fe.ScheduleRecord, error) {
	rows, err := s.pool.Query(ctx, fmt.Sprintf(`
		SELECT name, cron, workflow_name, input, last_fired_at, next_fire_at
		FROM %s.schedules ORDER BY name ASC`, s.schema))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []fe.ScheduleRecord
	for rows.Next() {
		var rec fe.ScheduleRecord
		if err := rows.Scan(&rec.Name, &rec.Cron, &rec.WorkflowName, &rec.Input, &rec.LastFiredAt, &rec.NextFireAt); err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

// UpdateScheduleFired advances the schedule to its next firing. The WHERE
// clause on next_fire_at makes the advance a claim: only the node whose view of
// next_fire_at is still current wins, which prevents duplicate firing across
// nodes.
func (s *Store) UpdateScheduleFired(ctx context.Context, name string, lastFired, nextFire time.Time) error {
	_, err := s.pool.Exec(ctx, fmt.Sprintf(`
		UPDATE %s.schedules
		SET last_fired_at = $2, next_fire_at = $3
		WHERE name = $1 AND next_fire_at <= $2`, s.schema),
		name, lastFired, nextFire)
	return err
}

func (s *Store) InsertTimer(ctx context.Context, rec fe.TimerRecord) error {
	_, err := s.pool.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s.timers (id, workflow_id, fire_at, fired)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (id) DO NOTHING`, s.schema),
		rec.ID, rec.WorkflowID, rec.FireAt, rec.Fired)
	return err
}

func (s *Store) GetTimer(ctx context.Context, id string) (*fe.TimerRecord, error) {
	var rec fe.TimerRecord
	err := s.pool.QueryRow(ctx, fmt.Sprintf(`
		SELECT id, workflow_id, fire_at, fired FROM %s.timers WHERE id = $1`, s.schema), id).
		Scan(&rec.ID, &rec.WorkflowID, &rec.FireAt, &rec.Fired)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &rec, nil
}

func (s *Store) MarkTimerFired(ctx context.Context, id string) error {
	_, err := s.pool.Exec(ctx, fmt.Sprintf(
		`UPDATE %s.timers SET fired = TRUE WHERE id = $1`, s.schema), id)
	return err
}

// Drop removes the entire schema. Intended for tests.
func (s *Store) Drop(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %s CASCADE`, s.schema))
	return err
}

func (s *Store) Close() error {
	if s.ownsPool {
		s.pool.Close()
	}
	return nil
}
