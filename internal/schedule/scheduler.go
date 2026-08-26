// Package schedule drives a workflow to completion: it plans the graph
// into batches, advances the task state machine, honours conditions and
// concurrency budgets, retries failures and broadcasts lifecycle events.
package schedule

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"flowmesh/internal/clock"
	"flowmesh/internal/dag"
	"flowmesh/internal/event"
	"flowmesh/internal/hook"
	"flowmesh/internal/idgen"
	"flowmesh/internal/limits"
	"flowmesh/internal/logbuf"
	"flowmesh/internal/metrics"
	"flowmesh/internal/model"
	"flowmesh/internal/plan"
	"flowmesh/internal/registry"
	"flowmesh/internal/retry"
	"flowmesh/internal/state"
	"flowmesh/internal/validate"
)

// ErrNoWorkflow is returned when Run is called without a definition.
var ErrNoWorkflow = errors.New("schedule: workflow must not be nil")

// ErrNoRegistry is returned when a scheduler is built without a handler
// registry.
var ErrNoRegistry = errors.New("schedule: handler registry is required")

// The metric names published by the scheduler.
const (
	MetricRunsStarted    = "runs_started"
	MetricRunsSucceeded  = "runs_succeeded"
	MetricRunsFailed     = "runs_failed"
	MetricTasksStarted   = "tasks_started"
	MetricTasksSucceeded = "tasks_succeeded"
	MetricTasksFailed    = "tasks_failed"
	MetricTasksSkipped   = "tasks_skipped"
	MetricTasksCancelled = "tasks_cancelled"
	MetricTaskRetries    = "task_retries"
	MetricTaskDurationMS = "task_duration_ms"
)

// Options configures a Scheduler. Only Registry is mandatory; every
// other field falls back to a sensible default.
type Options struct {
	Clock       clock.Clock
	Bus         *event.Bus
	Registry    *registry.Registry
	Metrics     *metrics.Registry
	Logs        *logbuf.Ring
	Hooks       *hook.Chain
	Limiter     *limits.Limiter
	IDs         *idgen.Generator
	Policy      retry.Policy
	MaxParallel int
}

// Scheduler executes workflows.
type Scheduler struct {
	clock       clock.Clock
	bus         *event.Bus
	reg         *registry.Registry
	met         *metrics.Registry
	logs        *logbuf.Ring
	hooks       *hook.Chain
	limiter     *limits.Limiter
	ids         *idgen.Generator
	policy      retry.Policy
	maxParallel int
}

// New builds a scheduler from options.
func New(opts Options) (*Scheduler, error) {
	if opts.Registry == nil {
		return nil, ErrNoRegistry
	}
	c := opts.Clock
	if c == nil {
		c = clock.System()
	}
	bus := opts.Bus
	if bus == nil {
		bus = event.NewBus(c, 64)
	}
	met := opts.Metrics
	if met == nil {
		met = metrics.New()
	}
	logs := opts.Logs
	if logs == nil {
		logs = logbuf.MustNew(c, 512)
	}
	hooks := opts.Hooks
	if hooks == nil {
		hooks = hook.NewChain()
	}
	ids := opts.IDs
	if ids == nil {
		ids = idgen.MustNew("run", "flowmesh")
	}
	maxParallel := opts.MaxParallel
	if maxParallel < 1 {
		maxParallel = 4
	}
	limiter := opts.Limiter
	if limiter == nil {
		limiter = limits.MustNew(maxParallel)
	}
	policy := opts.Policy
	if policy.MaxAttempts < 1 {
		policy = retry.Default()
	}
	if err := met.NewHistogram(MetricTaskDurationMS, metrics.DefaultBounds()); err != nil {
		return nil, fmt.Errorf("schedule: register histogram: %w", err)
	}
	return &Scheduler{
		clock:       c,
		bus:         bus,
		reg:         opts.Registry,
		met:         met,
		logs:        logs,
		hooks:       hooks,
		limiter:     limiter,
		ids:         ids,
		policy:      policy.Normalize(),
		maxParallel: maxParallel,
	}, nil
}

// Bus exposes the event bus used by the scheduler.
func (s *Scheduler) Bus() *event.Bus { return s.bus }

// Metrics exposes the metric registry used by the scheduler.
func (s *Scheduler) Metrics() *metrics.Registry { return s.met }

// Logs exposes the log ring used by the scheduler.
func (s *Scheduler) Logs() *logbuf.Ring { return s.logs }

// Hooks exposes the lifecycle hook chain.
func (s *Scheduler) Hooks() *hook.Chain { return s.hooks }

// Limiter exposes the concurrency limiter.
func (s *Scheduler) Limiter() *limits.Limiter { return s.limiter }

// Policy returns the retry policy applied to tasks that do not override
// the attempt budget.
func (s *Scheduler) Policy() retry.Policy { return s.policy }

// MaxParallel reports the default fan-out of a batch.
func (s *Scheduler) MaxParallel() int { return s.maxParallel }

// Prepare validates a workflow and derives its execution plan without
// running anything.
func (s *Scheduler) Prepare(wf *model.Workflow) (*dag.Graph, *plan.Plan, error) {
	if wf == nil {
		return nil, nil, ErrNoWorkflow
	}
	if err := validate.Workflow(wf); err != nil {
		return nil, nil, err
	}
	if missing := s.reg.Missing(wf); len(missing) > 0 {
		return nil, nil, &registry.NotFoundError{Type: missing[0]}
	}
	g, err := wf.Graph()
	if err != nil {
		return nil, nil, err
	}
	p, err := plan.Build(g)
	if err != nil {
		return nil, nil, err
	}
	return g, p, nil
}

// Run executes a workflow and returns the resulting run record. A task
// failure is reported through the run state, not through the error; the
// error is reserved for problems that prevent execution from starting.
func (s *Scheduler) Run(ctx context.Context, wf *model.Workflow, vars map[string]string) (*model.Run, error) {
	g, p, err := s.Prepare(wf)
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}

	run := model.NewRun(s.ids.NextFor(wf.Name), wf, s.clock.Now())
	for key, value := range vars {
		run.SetVar(key, value)
	}
	for i := range run.Tasks {
		batch, batchErr := p.BatchOf(run.Tasks[i].Name)
		if batchErr != nil {
			return nil, batchErr
		}
		run.Tasks[i].Batch = batch
	}

	ex := &execution{sched: s, run: run, wf: wf, graph: g, plan: p}
	runCtx, cancel := context.WithCancel(ctx)
	ex.runCtx = runCtx
	ex.cancel = cancel
	defer cancel()
	ex.start(ctx)
	ex.executeBatches()
	ex.finish(ctx)
	return run, nil
}

// execution holds the mutable state of a single run.
type execution struct {
	sched *Scheduler
	mu    sync.Mutex
	run   *model.Run
	wf    *model.Workflow
	graph *dag.Graph
	plan  *plan.Plan
	// stop is set once a critical task failed or the context was
	// cancelled; remaining work is then abandoned.
	stop bool
	// runCtx is the run scoped context. It is the caller's context
	// derived with a cancel that setStopped triggers, so a critical
	// failure wakes every task parked in limiter.Acquire.
	runCtx context.Context
	cancel context.CancelFunc
}

func (e *execution) start(ctx context.Context) {
	s := e.sched
	now := s.clock.Now()
	e.mu.Lock()
	e.run.StartedAt = now
	e.run.State = state.Running
	e.mu.Unlock()

	_ = s.met.Inc(MetricRunsStarted)
	s.logs.Infof(e.run.ID, "", "run started for workflow "+e.wf.Name)
	s.bus.Publish(event.Event{
		Kind:    event.KindRunStarted,
		RunID:   e.run.ID,
		Message: "run started",
		Fields: map[string]string{
			"workflow": e.wf.Name,
			"tasks":    fmt.Sprintf("%d", len(e.run.Tasks)),
			"batches":  fmt.Sprintf("%d", e.plan.BatchCount()),
		},
	})
	e.fireHook(ctx, hook.Context{Phase: hook.PhaseRunStart, Run: e.run})
}

func (e *execution) executeBatches() {
	ctx := e.runCtx
	for _, batch := range e.plan.Batches() {
		if e.stopped() {
			e.abandon(batch.Nodes, "run stopped")
			continue
		}
		if err := ctx.Err(); err != nil {
			e.setStopped()
			e.abandon(batch.Nodes, "context cancelled")
			continue
		}
		e.runBatch(ctx, batch)
	}
}

func (e *execution) runBatch(ctx context.Context, batch plan.Batch) {
	s := e.sched
	s.bus.Publish(event.Event{
		Kind:    event.KindBatchStarted,
		RunID:   e.run.ID,
		Message: fmt.Sprintf("batch %d started", batch.Index),
		Fields:  map[string]string{"size": fmt.Sprintf("%d", batch.Size())},
	})

	// The fan-out never exceeds the batch size, so a worker only ever
	// waits on a concurrency token. It is also capped by the limiter's
	// global capacity: the scheduler must never start more competing
	// tasks than the limiter can ever grant, otherwise every oversubscribed
	// task spins on TryAcquire and inflates the rejected counter.
	slots := s.maxParallel
	if globalCap := s.limiter.Global(); globalCap > 0 && slots > globalCap {
		slots = globalCap
	}
	if slots > batch.Size() {
		slots = batch.Size()
	}
	if slots < 1 {
		slots = 1
	}
	sem := make(chan struct{}, slots)
	var wg sync.WaitGroup
	for _, name := range batch.Nodes {
		task, ok := e.wf.Task(name)
		if !ok {
			continue
		}
		wg.Add(1)
		go func(task model.Task) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			e.runTask(ctx, task)
		}(task)
	}
	wg.Wait()

	s.bus.Publish(event.Event{
		Kind:    event.KindBatchFinished,
		RunID:   e.run.ID,
		Message: fmt.Sprintf("batch %d finished", batch.Index),
		Fields:  map[string]string{"size": fmt.Sprintf("%d", batch.Size())},
	})
}

func (e *execution) finish(ctx context.Context) {
	s := e.sched
	now := s.clock.Now()

	e.mu.Lock()
	states := make([]state.State, 0, len(e.run.Tasks))
	for _, task := range e.run.Tasks {
		states = append(states, task.State)
	}
	e.run.FinishedAt = now
	e.run.State = state.Aggregate(states)
	if e.run.State == state.Failed && e.run.Error == "" {
		e.run.Error = firstFailure(e.run)
	}
	final := e.run.State
	e.mu.Unlock()

	switch final {
	case state.Succeeded:
		_ = s.met.Inc(MetricRunsSucceeded)
	case state.Failed, state.Cancelled:
		_ = s.met.Inc(MetricRunsFailed)
	}

	s.logs.Infof(e.run.ID, "", "run finished with state "+string(final))
	s.bus.Publish(event.Event{
		Kind:    event.KindRunFinished,
		RunID:   e.run.ID,
		Message: "run finished",
		Fields: map[string]string{
			"state":    string(final),
			"duration": e.run.Duration().String(),
		},
	})
	e.fireHook(ctx, hook.Context{Phase: hook.PhaseRunEnd, Run: e.run})
}

// abandon cancels every still active task of a batch.
func (e *execution) abandon(names []string, reason string) {
	s := e.sched
	for _, name := range names {
		e.mu.Lock()
		tr, ok := e.run.TaskRun(name)
		if !ok || !state.Active(tr.State) {
			e.mu.Unlock()
			continue
		}
		next, err := state.Advance(tr.State, state.Cancelled)
		if err != nil {
			e.mu.Unlock()
			continue
		}
		tr.State = next
		tr.FinishedAt = s.clock.Now()
		tr.SkipReason = reason
		e.mu.Unlock()

		_ = s.met.Inc(MetricTasksCancelled)
		s.logs.Append(logbuf.LevelWarn, e.run.ID, name, "task cancelled: "+reason)
		s.bus.Publish(event.Event{
			Kind:    event.KindTaskCancelled,
			RunID:   e.run.ID,
			TaskID:  name,
			Message: reason,
		})
	}
}

func (e *execution) stopped() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.stop
}

func (e *execution) setStopped() {
	e.mu.Lock()
	if !e.stop && e.cancel != nil {
		// Wake every task parked in limiter.Acquire so they observe the
		// stop and abandon instead of blocking on a token that will never
		// matter.
		e.cancel()
	}
	e.stop = true
	e.mu.Unlock()
}

func (e *execution) fireHook(ctx context.Context, hc hook.Context) {
	if err := e.sched.hooks.Fire(ctx, hc); err != nil {
		e.sched.logs.Append(logbuf.LevelWarn, e.run.ID, hc.TaskName, err.Error())
	}
}

func firstFailure(run *model.Run) string {
	for _, task := range run.Tasks {
		if task.State == state.Failed && task.Error != "" {
			return fmt.Sprintf("task %s failed: %s", task.Name, task.Error)
		}
	}
	return "run failed"
}
