package flowengine

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// WorkflowContext is passed to a running workflow function. It carries the
// workflow identity, a context.Context for cancellation, and the memoized
// results of already-completed steps so that replays are deterministic.
//
// A WorkflowContext is not safe for concurrent use by multiple goroutines: a
// workflow body is expected to drive its steps sequentially.
type WorkflowContext struct {
	ctx        context.Context
	engine     *Engine
	workflowID string
	name       string

	nextStepID int
	completed  map[int]StepResult
}

// Context returns the underlying context.Context for the execution.
func (w *WorkflowContext) Context() context.Context { return w.ctx }

// WorkflowID returns the unique ID of this workflow execution.
func (w *WorkflowContext) WorkflowID() string { return w.workflowID }

// nextStep allocates the next sequential step ID.
func (w *WorkflowContext) nextStep() int {
	id := w.nextStepID
	w.nextStepID++
	return id
}

// lookupStep returns a memoized step result if one was recorded on a prior
// execution.
func (w *WorkflowContext) lookupStep(stepID int) (StepResult, bool) {
	// Prefer the in-memory map populated from the durable history at start.
	if r, ok := w.completed[stepID]; ok {
		return r, true
	}
	// Fall back to the hot cache in the StateStore.
	if r, ok, err := w.engine.state.GetCachedStep(w.ctx, w.workflowID, stepID); err == nil && ok {
		w.completed[stepID] = r
		return r, true
	}
	return StepResult{}, false
}

// recordStep persists a step result to both the durable history and the hot
// cache.
func (w *WorkflowContext) recordStep(stepID int, name string, res StepResult, started, completed time.Time) error {
	rec := StepRecord{
		WorkflowID:  w.workflowID,
		StepID:      stepID,
		Name:        name,
		Output:      res.Output,
		Error:       res.Error,
		StartedAt:   started,
		CompletedAt: completed,
	}
	if err := w.engine.history.RecordStep(w.ctx, rec); err != nil {
		return err
	}
	w.completed[stepID] = res
	// Best-effort cache; a miss simply falls back to history.
	_ = w.engine.state.CacheStep(w.ctx, w.workflowID, stepID, res)
	return nil
}

// RunStep executes fn exactly once for the lifetime of the workflow, even
// across crashes and retries. On the first execution the result is checkpointed
// to the HistoryStore; on any replay the checkpointed value is returned without
// running fn again. This is the fundamental durability primitive: side effects
// wrapped in a step are not repeated on recovery.
func RunStep[O any](w *WorkflowContext, name string, fn func(context.Context) (O, error)) (O, error) {
	var zero O
	stepID := w.nextStep()

	if res, ok := w.lookupStep(stepID); ok {
		if res.Error != "" {
			return zero, fmt.Errorf("%s", res.Error)
		}
		var out O
		if len(res.Output) > 0 {
			if err := json.Unmarshal(res.Output, &out); err != nil {
				return zero, fmt.Errorf("flowengine: decoding memoized step %q: %w", name, err)
			}
		}
		return out, nil
	}

	started := w.engine.now()
	out, runErr := fn(w.ctx)
	completed := w.engine.now()

	res := StepResult{}
	if runErr != nil {
		res.Error = runErr.Error()
	} else {
		encoded, err := json.Marshal(out)
		if err != nil {
			return zero, fmt.Errorf("flowengine: encoding step %q output: %w", name, err)
		}
		res.Output = encoded
	}

	if err := w.recordStep(stepID, name, res, started, completed); err != nil {
		return zero, fmt.Errorf("flowengine: recording step %q: %w", name, err)
	}

	if runErr != nil {
		return zero, runErr
	}
	return out, nil
}

// Sleep durably pauses the workflow for at least d. The wake time is
// checkpointed as a step, so on recovery the workflow sleeps only for the
// remaining time rather than restarting the full duration.
func (w *WorkflowContext) Sleep(d time.Duration) error {
	wakeAtStr, err := RunStep(w, "flowengine.sleep", func(context.Context) (string, error) {
		return w.engine.now().Add(d).Format(time.RFC3339Nano), nil
	})
	if err != nil {
		return err
	}
	wakeAt, err := time.Parse(time.RFC3339Nano, wakeAtStr)
	if err != nil {
		return fmt.Errorf("flowengine: parsing sleep wake time: %w", err)
	}
	remaining := time.Until(wakeAt)
	if remaining <= 0 {
		return nil
	}
	select {
	case <-time.After(remaining):
		return nil
	case <-w.ctx.Done():
		return w.ctx.Err()
	}
}
