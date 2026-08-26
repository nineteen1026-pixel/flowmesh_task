package schedule

import (
	"context"
	"errors"
	"fmt"
	"time"

	"flowmesh/internal/event"
	"flowmesh/internal/expr"
	"flowmesh/internal/hook"
	"flowmesh/internal/logbuf"
	"flowmesh/internal/model"
	"flowmesh/internal/registry"
	"flowmesh/internal/retry"
	"flowmesh/internal/state"
)

// ErrTimeout is the error recorded when a task attempt exceeds its
// configured timeout.
var ErrTimeout = errors.New("schedule: task attempt timed out")

// ErrCancelled is the error recorded when a task is abandoned because
// the context was cancelled.
var ErrCancelled = errors.New("schedule: task cancelled")

// runTask drives a single task through its lifecycle.
func (e *execution) runTask(ctx context.Context, task model.Task) {
	if reason, blocked := e.blockedBy(task); blocked {
		e.skip(task.Name, reason)
		return
	}
	if e.stopped() {
		e.abandon([]string{task.Name}, "run stopped")
		return
	}
	if err := ctx.Err(); err != nil {
		e.abandon([]string{task.Name}, "context cancelled")
		return
	}

	allowed, err := e.condition(task)
	if err != nil {
		e.fail(task, fmt.Sprintf("condition %q: %v", task.When, err))
		return
	}
	if !allowed {
		e.skip(task.Name, fmt.Sprintf("condition %q evaluated to false", task.When))
		return
	}

	if !e.advance(task.Name, state.Ready) {
		return
	}
	e.sched.bus.Publish(event.Event{
		Kind:   event.KindTaskReady,
		RunID:  e.run.ID,
		TaskID: task.Name,
	})

	if !e.acquire(ctx, task) {
		return
	}
	defer func() { _ = e.sched.limiter.Release(task.Type) }()

	e.execute(ctx, task)
}

// blockedBy reports whether an upstream task prevents this one from
// running, together with a human readable reason.
func (e *execution) blockedBy(task model.Task) (string, bool) {
	preds, err := e.graph.Predecessors(task.Name)
	if err != nil {
		return err.Error(), true
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, pred := range preds {
		tr, ok := e.run.TaskRun(pred)
		if !ok {
			return fmt.Sprintf("upstream %q is unknown", pred), true
		}
		if tr.State != state.Succeeded {
			return fmt.Sprintf("upstream %q ended as %s", pred, tr.State), true
		}
	}
	return "", false
}

// condition evaluates the optional `when` expression of a task.
func (e *execution) condition(task model.Task) (bool, error) {
	if task.When == "" {
		return true, nil
	}
	return expr.Eval(task.When, e.env())
}

// env snapshots the variables visible to condition expressions.
func (e *execution) env() expr.MapEnv {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make(expr.MapEnv, len(e.run.Vars)+len(e.run.Tasks)+2)
	for key, value := range e.run.Vars {
		out[key] = value
	}
	out["run.id"] = e.run.ID
	out["run.workflow"] = e.run.Workflow
	for _, tr := range e.run.Tasks {
		out["state."+tr.Name] = string(tr.State)
	}
	return out
}

// acquire takes the per type concurrency token, blocking until one frees
// up. It reports false when the task was cancelled while waiting. Using
// the limiter's queueing Acquire (rather than a tight TryAcquire retry
// loop) means waiters never inflate the rejected counter.
func (e *execution) acquire(ctx context.Context, task model.Task) bool {
	if err := e.sched.limiter.Acquire(ctx, task.Type); err == nil {
		return true
	}
	if err := ctx.Err(); err != nil {
		e.abandon([]string{task.Name}, "context cancelled")
		return false
	}
	if e.stopped() {
		e.abandon([]string{task.Name}, "run stopped")
		return false
	}
	// An exhausted per key limit with no progress path: treat it as a
	// cancellation rather than spinning.
	e.abandon([]string{task.Name}, "context cancelled")
	return false
}

// execute runs the attempt loop of a task that is cleared to start.
func (e *execution) execute(ctx context.Context, task model.Task) {
	s := e.sched
	handler, err := s.reg.Lookup(task.Type)
	if err != nil {
		e.fail(task, err.Error())
		return
	}
	policy := s.policy
	if task.MaxAttempts > 0 {
		policy = policy.WithMaxAttempts(task.MaxAttempts)
	}
	sleeper := retry.NewSleeper(policy, s.clock)

	if !e.advance(task.Name, state.Running) {
		return
	}
	started := s.clock.Now()
	e.mu.Lock()
	if tr, ok := e.run.TaskRun(task.Name); ok {
		tr.StartedAt = started
	}
	e.mu.Unlock()
	_ = s.met.Inc(MetricTasksStarted)
	s.logs.Infof(e.run.ID, task.Name, "task started")
	s.bus.Publish(event.Event{
		Kind:   event.KindTaskStarted,
		RunID:  e.run.ID,
		TaskID: task.Name,
		Fields: map[string]string{"type": task.Type},
	})
	e.fireHook(ctx, hook.Context{
		Phase:    hook.PhaseTaskStart,
		Run:      e.run,
		TaskName: task.Name,
	})

	var lastErr error
	var result registry.Result
	for attempt := 1; ; attempt++ {
		e.mu.Lock()
		if tr, ok := e.run.TaskRun(task.Name); ok {
			tr.Attempts = attempt
		}
		e.mu.Unlock()

		result, lastErr = e.attempt(ctx, handler, task, attempt)
		if lastErr == nil {
			break
		}
		if !policy.ShouldRetry(attempt, lastErr) {
			break
		}
		_ = s.met.Inc(MetricTaskRetries)
		s.logs.Append(logbuf.LevelWarn, e.run.ID, task.Name,
			fmt.Sprintf("attempt %d failed: %v", attempt, lastErr))
		s.bus.Publish(event.Event{
			Kind:    event.KindTaskRetrying,
			RunID:   e.run.ID,
			TaskID:  task.Name,
			Message: lastErr.Error(),
			Fields:  map[string]string{"attempt": fmt.Sprintf("%d", attempt)},
		})
		if !e.advance(task.Name, state.Ready) {
			return
		}
		sleeper.Wait(attempt, seedFor(e.run.ID, task.Name, attempt))
		if !e.advance(task.Name, state.Running) {
			return
		}
	}

	finished := s.clock.Now()
	elapsed := finished.Sub(started)
	_ = s.met.Observe(MetricTaskDurationMS, float64(elapsed)/float64(time.Millisecond))

	if lastErr != nil {
		e.finishFailure(ctx, task, lastErr, finished)
		return
	}
	e.finishSuccess(ctx, task, result, finished)
}

// attempt performs one handler invocation, applying the per attempt
// timeout when the task declares one. The handler runs on its own
// goroutine and reports into a buffered channel, so a handler that
// outlives its timeout still finishes without blocking on the send.
func (e *execution) attempt(ctx context.Context, handler registry.Handler, task model.Task, n int) (registry.Result, error) {
	type outcome struct {
		result registry.Result
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		result, err := handler.Execute(ctx, task, n)
		done <- outcome{result: result, err: err}
	}()

	if task.TimeoutMS <= 0 {
		select {
		case out := <-done:
			return out.result, out.err
		case <-ctx.Done():
			return registry.Result{}, ErrCancelled
		}
	}

	timeout := time.Duration(task.TimeoutMS) * time.Millisecond
	timer := e.sched.clock.After(timeout)
	select {
	case out := <-done:
		return out.result, out.err
	case <-timer:
		return registry.Result{}, fmt.Errorf("%w after %s", ErrTimeout, timeout)
	case <-ctx.Done():
		return registry.Result{}, ErrCancelled
	}
}

func (e *execution) finishSuccess(ctx context.Context, task model.Task, result registry.Result, at time.Time) {
	s := e.sched
	if !e.advance(task.Name, state.Succeeded) {
		return
	}
	e.mu.Lock()
	if tr, ok := e.run.TaskRun(task.Name); ok {
		tr.FinishedAt = at
		tr.Error = ""
	}
	if result.Output != "" {
		e.run.SetVar("output."+task.Name, result.Output)
	}
	e.mu.Unlock()

	_ = s.met.Inc(MetricTasksSucceeded)
	message := "task succeeded"
	if result.Note != "" {
		message += ": " + result.Note
	}
	s.logs.Infof(e.run.ID, task.Name, message)
	s.bus.Publish(event.Event{
		Kind:    event.KindTaskSucceeded,
		RunID:   e.run.ID,
		TaskID:  task.Name,
		Message: result.Note,
	})
	e.fireHook(ctx, hook.Context{
		Phase:    hook.PhaseTaskEnd,
		Run:      e.run,
		TaskName: task.Name,
	})
}

func (e *execution) finishFailure(ctx context.Context, task model.Task, cause error, at time.Time) {
	s := e.sched
	if !e.advance(task.Name, state.Failed) {
		return
	}
	e.mu.Lock()
	if tr, ok := e.run.TaskRun(task.Name); ok {
		tr.FinishedAt = at
		tr.Error = cause.Error()
	}
	if task.Critical {
		e.stop = true
		if e.run.Error == "" {
			e.run.Error = fmt.Sprintf("critical task %s failed: %v", task.Name, cause)
		}
	}
	e.mu.Unlock()

	_ = s.met.Inc(MetricTasksFailed)
	s.logs.Errorf(e.run.ID, task.Name, "task failed: "+cause.Error())
	s.bus.Publish(event.Event{
		Kind:    event.KindTaskFailed,
		RunID:   e.run.ID,
		TaskID:  task.Name,
		Message: cause.Error(),
	})
	e.fireHook(ctx, hook.Context{
		Phase:    hook.PhaseTaskEnd,
		Run:      e.run,
		TaskName: task.Name,
		Err:      cause,
	})
}

// fail records a task failure that happened before the attempt loop
// started, such as an unresolvable handler or a broken condition.
func (e *execution) fail(task model.Task, message string) {
	s := e.sched
	e.mu.Lock()
	tr, ok := e.run.TaskRun(task.Name)
	if !ok || !state.Active(tr.State) {
		e.mu.Unlock()
		return
	}
	if tr.State == state.Pending {
		if next, err := state.Advance(tr.State, state.Ready); err == nil {
			tr.State = next
		}
	}
	if next, err := state.Advance(tr.State, state.Running); err == nil {
		tr.State = next
	}
	if next, err := state.Advance(tr.State, state.Failed); err == nil {
		tr.State = next
	}
	tr.Error = message
	tr.FinishedAt = s.clock.Now()
	if task.Critical {
		e.stop = true
		if e.run.Error == "" {
			e.run.Error = fmt.Sprintf("critical task %s failed: %s", task.Name, message)
		}
	}
	e.mu.Unlock()

	_ = s.met.Inc(MetricTasksFailed)
	s.logs.Errorf(e.run.ID, task.Name, "task failed: "+message)
	s.bus.Publish(event.Event{
		Kind:    event.KindTaskFailed,
		RunID:   e.run.ID,
		TaskID:  task.Name,
		Message: message,
	})
}

// skip marks a task as skipped with the given reason.
func (e *execution) skip(name, reason string) {
	s := e.sched
	e.mu.Lock()
	tr, ok := e.run.TaskRun(name)
	if !ok || !state.Active(tr.State) {
		e.mu.Unlock()
		return
	}
	next, err := state.Advance(tr.State, state.Skipped)
	if err != nil {
		e.mu.Unlock()
		return
	}
	tr.State = next
	tr.SkipReason = reason
	tr.FinishedAt = s.clock.Now()
	e.mu.Unlock()

	_ = s.met.Inc(MetricTasksSkipped)
	s.logs.Infof(e.run.ID, name, "task skipped: "+reason)
	s.bus.Publish(event.Event{
		Kind:    event.KindTaskSkipped,
		RunID:   e.run.ID,
		TaskID:  name,
		Message: reason,
	})
}

// advance moves a task to the given state, reporting whether the
// transition was applied.
func (e *execution) advance(name string, to state.State) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	tr, ok := e.run.TaskRun(name)
	if !ok {
		return false
	}
	next, err := state.Advance(tr.State, to)
	if err != nil {
		return false
	}
	tr.State = next
	return true
}

// seedFor derives a deterministic jitter seed from the run, the task and
// the attempt number.
func seedFor(runID, task string, attempt int) uint64 {
	const (
		offset64 = uint64(14695981039346656037)
		prime64  = uint64(1099511628211)
	)
	h := offset64
	for _, part := range []string{runID, task, fmt.Sprintf("%d", attempt)} {
		for i := 0; i < len(part); i++ {
			h ^= uint64(part[i])
			h *= prime64
		}
		h ^= uint64('|')
		h *= prime64
	}
	return h
}
