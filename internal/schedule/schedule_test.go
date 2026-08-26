package schedule

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"flowmesh/internal/clock"
	"flowmesh/internal/event"
	"flowmesh/internal/hook"
	"flowmesh/internal/limits"
	"flowmesh/internal/logbuf"
	"flowmesh/internal/metrics"
	"flowmesh/internal/model"
	"flowmesh/internal/registry"
	"flowmesh/internal/retry"
	"flowmesh/internal/state"
)

// chainWorkflow is a -> b -> c with a second leaf d hanging off a.
func chainWorkflow() *model.Workflow {
	return &model.Workflow{
		Name:        "test",
		Version:     "1.0.0",
		MaxParallel: 2,
		Tasks: []model.Task{
			{Name: "a", Type: "ok"},
			{Name: "b", Type: "ok", Deps: []string{"a"}},
			{Name: "c", Type: "ok", Deps: []string{"b"}},
			{Name: "d", Type: "ok", Deps: []string{"a"}},
		},
	}
}

func okRegistry() *registry.Registry {
	reg := registry.New()
	_ = reg.RegisterFunc("ok", func(ctx context.Context, task model.Task, attempt int) (registry.Result, error) {
		return registry.Result{Output: task.Name + "-out", Note: "done"}, nil
	})
	return reg
}

func newScheduler(t *testing.T, reg *registry.Registry, c clock.Clock) *Scheduler {
	t.Helper()
	s, err := New(Options{
		Clock:       c,
		Registry:    reg,
		MaxParallel: 2,
		Policy:      retry.Policy{MaxAttempts: 3, BaseDelay: time.Millisecond, Multiplier: 2},
	})
	if err != nil {
		t.Fatalf("New error: %v", err)
	}
	return s
}

func statesOf(run *model.Run) map[string]state.State {
	out := make(map[string]state.State, len(run.Tasks))
	for _, task := range run.Tasks {
		out[task.Name] = task.State
	}
	return out
}

func TestNewRequiresRegistry(t *testing.T) {
	if _, err := New(Options{}); !errors.Is(err, ErrNoRegistry) {
		t.Fatalf("New without a registry error = %v", err)
	}
}

func TestNewInstallsDefaults(t *testing.T) {
	s, err := New(Options{Registry: okRegistry()})
	if err != nil {
		t.Fatalf("New error: %v", err)
	}
	if s.Bus() == nil || s.Metrics() == nil || s.Logs() == nil || s.Hooks() == nil || s.Limiter() == nil {
		t.Fatalf("New left a dependency nil")
	}
	if s.MaxParallel() != 4 {
		t.Fatalf("MaxParallel() = %d, want the default 4", s.MaxParallel())
	}
	if s.Policy().MaxAttempts != retry.Default().MaxAttempts {
		t.Fatalf("Policy() = %+v", s.Policy())
	}
}

func TestRunRejectsNilWorkflow(t *testing.T) {
	s := newScheduler(t, okRegistry(), clock.NewFake())
	if _, err := s.Run(context.Background(), nil, nil); !errors.Is(err, ErrNoWorkflow) {
		t.Fatalf("Run(nil) error = %v", err)
	}
}

func TestRunRejectsInvalidWorkflow(t *testing.T) {
	s := newScheduler(t, okRegistry(), clock.NewFake())
	broken := &model.Workflow{Name: "", Tasks: nil}
	if _, err := s.Run(context.Background(), broken, nil); err == nil {
		t.Fatalf("Run accepted an invalid workflow")
	}
}

func TestRunRejectsMissingHandler(t *testing.T) {
	s := newScheduler(t, registry.New(), clock.NewFake())
	var notFound *registry.NotFoundError
	if _, err := s.Run(context.Background(), chainWorkflow(), nil); !errors.As(err, &notFound) {
		t.Fatalf("Run error = %v, want NotFoundError", err)
	}
}

func TestHappyPath(t *testing.T) {
	fake := clock.NewFake()
	s := newScheduler(t, okRegistry(), fake)
	sub, err := s.Bus().SubscribeBuffered("test", 256)
	if err != nil {
		t.Fatalf("Subscribe error: %v", err)
	}

	run, err := s.Run(context.Background(), chainWorkflow(), map[string]string{"mode": "full"})
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if run.State != state.Succeeded {
		t.Fatalf("run state = %s, error=%q", run.State, run.Error)
	}
	for name, st := range statesOf(run) {
		if st != state.Succeeded {
			t.Fatalf("task %s = %s", name, st)
		}
	}
	if run.ID == "" || run.Workflow != "test" || run.Version != "1.0.0" {
		t.Fatalf("run header = %+v", run)
	}
	if value, ok := run.Var("output.a"); !ok || value != "a-out" {
		t.Fatalf("task output was not published: %q", value)
	}
	if value, _ := run.Var("mode"); value != "full" {
		t.Fatalf("input variable was lost")
	}
	if run.Tasks[2].Batch != 2 {
		t.Fatalf("batch index of c = %d, want 2", run.Tasks[2].Batch)
	}

	snap := s.Metrics().Snapshot()
	if value, _ := snap.Counter(MetricRunsStarted); value != 1 {
		t.Errorf("%s = %d", MetricRunsStarted, value)
	}
	if value, _ := snap.Counter(MetricRunsSucceeded); value != 1 {
		t.Errorf("%s = %d", MetricRunsSucceeded, value)
	}
	if value, _ := snap.Counter(MetricTasksSucceeded); value != 4 {
		t.Errorf("%s = %d", MetricTasksSucceeded, value)
	}
	if h, ok := snap.Histogram(MetricTaskDurationMS); !ok || h.Count != 4 {
		t.Errorf("duration histogram = %+v", h)
	}

	s.Bus().Unsubscribe(sub)
	kinds := make(map[event.Kind]int)
	for ev := range sub.C() {
		kinds[ev.Kind]++
	}
	for _, kind := range []event.Kind{
		event.KindRunStarted, event.KindRunFinished,
		event.KindBatchStarted, event.KindBatchFinished,
		event.KindTaskReady, event.KindTaskStarted, event.KindTaskSucceeded,
	} {
		if kinds[kind] == 0 {
			t.Errorf("no %s event was published", kind)
		}
	}
	if len(s.Logs().ByRun(run.ID)) == 0 {
		t.Errorf("nothing was logged for the run")
	}
}

func TestRetryThenSucceed(t *testing.T) {
	reg := okRegistry()
	var mu sync.Mutex
	calls := 0
	_ = reg.RegisterFunc("flaky", func(ctx context.Context, task model.Task, attempt int) (registry.Result, error) {
		mu.Lock()
		defer mu.Unlock()
		calls++
		if calls < 3 {
			return registry.Result{}, errors.New("transient")
		}
		return registry.Result{Note: "recovered"}, nil
	})

	fake := clock.NewFake()
	s := newScheduler(t, reg, fake)
	wf := chainWorkflow()
	wf.Tasks[1].Type = "flaky"

	run, err := s.Run(context.Background(), wf, nil)
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if run.State != state.Succeeded {
		t.Fatalf("run state = %s (%s)", run.State, run.Error)
	}
	tr, _ := run.TaskRun("b")
	if tr.Attempts != 3 {
		t.Fatalf("attempts = %d, want 3", tr.Attempts)
	}
	if tr.State != state.Succeeded || tr.Error != "" {
		t.Fatalf("task b = %s %q", tr.State, tr.Error)
	}
	if value, _ := s.Metrics().Snapshot().Counter(MetricTaskRetries); value != 2 {
		t.Fatalf("%s = %d, want 2", MetricTaskRetries, value)
	}
	if fake.Now().Equal(clock.Epoch) {
		t.Fatalf("the retry backoff did not consume any time")
	}
}

func TestRetryBudgetExhausted(t *testing.T) {
	reg := okRegistry()
	_ = reg.RegisterFunc("boom", func(ctx context.Context, task model.Task, attempt int) (registry.Result, error) {
		return registry.Result{}, errors.New("always fails")
	})
	s := newScheduler(t, reg, clock.NewFake())
	wf := chainWorkflow()
	wf.Tasks[1].Type = "boom"
	wf.Tasks[1].MaxAttempts = 2

	run, err := s.Run(context.Background(), wf, nil)
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	tr, _ := run.TaskRun("b")
	if tr.Attempts != 2 {
		t.Fatalf("attempts = %d, want 2", tr.Attempts)
	}
	if tr.State != state.Failed || !strings.Contains(tr.Error, "always fails") {
		t.Fatalf("task b = %s %q", tr.State, tr.Error)
	}
	if run.State != state.Failed {
		t.Fatalf("run state = %s", run.State)
	}
	if !strings.Contains(run.Error, "task b failed") {
		t.Fatalf("run error = %q", run.Error)
	}
}

func TestPermanentErrorIsNotRetried(t *testing.T) {
	reg := okRegistry()
	calls := 0
	var mu sync.Mutex
	_ = reg.RegisterFunc("boom", func(ctx context.Context, task model.Task, attempt int) (registry.Result, error) {
		mu.Lock()
		calls++
		mu.Unlock()
		return registry.Result{}, retry.Permanent(errors.New("bad config"))
	})
	s := newScheduler(t, reg, clock.NewFake())
	wf := chainWorkflow()
	wf.Tasks[1].Type = "boom"

	run, err := s.Run(context.Background(), wf, nil)
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if calls != 1 {
		t.Fatalf("handler ran %d times, want 1", calls)
	}
	if tr, _ := run.TaskRun("b"); tr.State != state.Failed {
		t.Fatalf("task b = %s", tr.State)
	}
}

func TestDownstreamOfFailureIsSkipped(t *testing.T) {
	reg := okRegistry()
	_ = reg.RegisterFunc("boom", func(ctx context.Context, task model.Task, attempt int) (registry.Result, error) {
		return registry.Result{}, errors.New("nope")
	})
	s := newScheduler(t, reg, clock.NewFake())
	wf := chainWorkflow()
	wf.Tasks[1].Type = "boom"
	wf.Tasks[1].MaxAttempts = 1

	run, err := s.Run(context.Background(), wf, nil)
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	states := statesOf(run)
	if states["a"] != state.Succeeded || states["d"] != state.Succeeded {
		t.Fatalf("unrelated tasks = %v", states)
	}
	if states["b"] != state.Failed {
		t.Fatalf("failing task = %s", states["b"])
	}
	if states["c"] != state.Skipped {
		t.Fatalf("downstream task = %s, want skipped", states["c"])
	}
	tr, _ := run.TaskRun("c")
	if !strings.Contains(tr.SkipReason, "upstream") {
		t.Fatalf("skip reason = %q", tr.SkipReason)
	}
	if run.State != state.Failed {
		t.Fatalf("run state = %s", run.State)
	}
}

func TestCriticalFailureStopsLaterBatches(t *testing.T) {
	reg := okRegistry()
	_ = reg.RegisterFunc("boom", func(ctx context.Context, task model.Task, attempt int) (registry.Result, error) {
		return registry.Result{}, errors.New("critical boom")
	})
	s := newScheduler(t, reg, clock.NewFake())
	wf := chainWorkflow()
	wf.Tasks[1].Type = "boom"
	wf.Tasks[1].MaxAttempts = 1
	wf.Tasks[1].Critical = true

	run, err := s.Run(context.Background(), wf, nil)
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	states := statesOf(run)
	if states["c"] != state.Cancelled {
		t.Fatalf("task c = %s, want cancelled", states["c"])
	}
	if !strings.Contains(run.Error, "critical task b failed") {
		t.Fatalf("run error = %q", run.Error)
	}
	if run.State != state.Failed {
		t.Fatalf("run state = %s", run.State)
	}
	if value, _ := s.Metrics().Snapshot().Counter(MetricTasksCancelled); value != 1 {
		t.Fatalf("%s = %d", MetricTasksCancelled, value)
	}
}

func TestConditionSkipsTask(t *testing.T) {
	s := newScheduler(t, okRegistry(), clock.NewFake())
	wf := chainWorkflow()
	wf.Tasks[3].When = `mode == "incremental"`

	run, err := s.Run(context.Background(), wf, map[string]string{"mode": "full"})
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	states := statesOf(run)
	if states["d"] != state.Skipped {
		t.Fatalf("task d = %s, want skipped", states["d"])
	}
	tr, _ := run.TaskRun("d")
	if !strings.Contains(tr.SkipReason, "condition") {
		t.Fatalf("skip reason = %q", tr.SkipReason)
	}
	if run.State != state.Succeeded {
		t.Fatalf("a skipped branch should not fail the run, got %s", run.State)
	}
	if value, _ := s.Metrics().Snapshot().Counter(MetricTasksSkipped); value != 1 {
		t.Fatalf("%s = %d", MetricTasksSkipped, value)
	}
}

func TestConditionCanReadTaskStates(t *testing.T) {
	s := newScheduler(t, okRegistry(), clock.NewFake())
	wf := chainWorkflow()
	wf.Tasks[3].When = `state.a == "succeeded"`

	run, err := s.Run(context.Background(), wf, nil)
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if states := statesOf(run); states["d"] != state.Succeeded {
		t.Fatalf("task d = %s", states["d"])
	}
}

func TestBrokenConditionFailsTask(t *testing.T) {
	s := newScheduler(t, okRegistry(), clock.NewFake())
	wf := chainWorkflow()
	wf.Tasks[3].When = `missing == "x"`

	run, err := s.Run(context.Background(), wf, nil)
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	tr, _ := run.TaskRun("d")
	if tr.State != state.Failed {
		t.Fatalf("task d = %s, want failed", tr.State)
	}
	if !strings.Contains(tr.Error, "unknown variable") {
		t.Fatalf("task error = %q", tr.Error)
	}
	if run.State != state.Failed {
		t.Fatalf("run state = %s", run.State)
	}
}

func TestCancelledContextCancelsEverything(t *testing.T) {
	s := newScheduler(t, okRegistry(), clock.NewFake())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	run, err := s.Run(ctx, chainWorkflow(), nil)
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	for name, st := range statesOf(run) {
		if st != state.Cancelled {
			t.Fatalf("task %s = %s, want cancelled", name, st)
		}
	}
	if run.State != state.Cancelled {
		t.Fatalf("run state = %s", run.State)
	}
}

func TestTaskTimeout(t *testing.T) {
	reg := registry.New()
	release := make(chan struct{})
	_ = reg.RegisterFunc("slow", func(ctx context.Context, task model.Task, attempt int) (registry.Result, error) {
		select {
		case <-release:
		case <-ctx.Done():
		}
		return registry.Result{}, nil
	})
	s, err := New(Options{
		Clock:       clock.System(),
		Registry:    reg,
		MaxParallel: 1,
		Policy:      retry.Policy{MaxAttempts: 1, BaseDelay: time.Millisecond, Multiplier: 1},
	})
	if err != nil {
		t.Fatalf("New error: %v", err)
	}
	wf := &model.Workflow{
		Name:        "slow",
		Version:     "1",
		MaxParallel: 1,
		Tasks:       []model.Task{{Name: "s", Type: "slow", TimeoutMS: 10, MaxAttempts: 1}},
	}

	run, err := s.Run(context.Background(), wf, nil)
	close(release)
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	tr, _ := run.TaskRun("s")
	if tr.State != state.Failed {
		t.Fatalf("task = %s, want failed", tr.State)
	}
	if !strings.Contains(tr.Error, ErrTimeout.Error()) {
		t.Fatalf("task error = %q", tr.Error)
	}
}

func TestPerTypeLimitSerialisesTasks(t *testing.T) {
	reg := registry.New()
	var mu sync.Mutex
	current, peak := 0, 0
	_ = reg.RegisterFunc("load", func(ctx context.Context, task model.Task, attempt int) (registry.Result, error) {
		mu.Lock()
		current++
		if current > peak {
			peak = current
		}
		mu.Unlock()
		time.Sleep(5 * time.Millisecond)
		mu.Lock()
		current--
		mu.Unlock()
		return registry.Result{}, nil
	})
	limiter := limits.MustNew(4)
	limiter.SetKeyLimit("load", 1)

	s, err := New(Options{
		Clock:       clock.System(),
		Registry:    reg,
		Limiter:     limiter,
		MaxParallel: 4,
	})
	if err != nil {
		t.Fatalf("New error: %v", err)
	}
	wf := &model.Workflow{
		Name:        "parallel",
		Version:     "1",
		MaxParallel: 4,
		Tasks: []model.Task{
			{Name: "l1", Type: "load"},
			{Name: "l2", Type: "load"},
			{Name: "l3", Type: "load"},
		},
	}
	run, err := s.Run(context.Background(), wf, nil)
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if run.State != state.Succeeded {
		t.Fatalf("run state = %s", run.State)
	}
	if peak != 1 {
		t.Fatalf("peak concurrency = %d, want 1", peak)
	}
	if limiter.InUse() != 0 {
		t.Fatalf("tokens leaked: %d still held", limiter.InUse())
	}
}

func TestHooksAreInvoked(t *testing.T) {
	chain := hook.NewChain()
	var mu sync.Mutex
	counts := map[hook.Phase]int{}
	for _, phase := range hook.Phases() {
		captured := phase
		_ = chain.RegisterFunc(captured, "count", func(ctx context.Context, hc hook.Context) error {
			mu.Lock()
			counts[captured]++
			mu.Unlock()
			return nil
		})
	}
	s, err := New(Options{
		Clock:    clock.NewFake(),
		Registry: okRegistry(),
		Hooks:    chain,
	})
	if err != nil {
		t.Fatalf("New error: %v", err)
	}
	if _, err := s.Run(context.Background(), chainWorkflow(), nil); err != nil {
		t.Fatalf("Run error: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if counts[hook.PhaseRunStart] != 1 || counts[hook.PhaseRunEnd] != 1 {
		t.Fatalf("run hooks = %v", counts)
	}
	if counts[hook.PhaseTaskStart] != 4 || counts[hook.PhaseTaskEnd] != 4 {
		t.Fatalf("task hooks = %v", counts)
	}
}

func TestFailingHookIsLoggedNotFatal(t *testing.T) {
	chain := hook.NewChain()
	_ = chain.RegisterFunc(hook.PhaseRunStart, "bad", func(ctx context.Context, hc hook.Context) error {
		return errors.New("hook exploded")
	})
	logs := logbuf.MustNew(clock.NewFake(), 64)
	s, err := New(Options{
		Clock:    clock.NewFake(),
		Registry: okRegistry(),
		Hooks:    chain,
		Logs:     logs,
		Metrics:  metrics.New(),
	})
	if err != nil {
		t.Fatalf("New error: %v", err)
	}
	run, err := s.Run(context.Background(), chainWorkflow(), nil)
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if run.State != state.Succeeded {
		t.Fatalf("a failing hook broke the run: %s", run.State)
	}
	if len(logs.Query(logbuf.Filter{Contains: "hook exploded"})) == 0 {
		t.Fatalf("the hook failure was not logged")
	}
}

func TestPrepareReturnsPlan(t *testing.T) {
	s := newScheduler(t, okRegistry(), clock.NewFake())
	g, p, err := s.Prepare(chainWorkflow())
	if err != nil {
		t.Fatalf("Prepare error: %v", err)
	}
	if g.Len() != 4 || p.BatchCount() != 3 {
		t.Fatalf("prepare = %d nodes, %d batches", g.Len(), p.BatchCount())
	}
	if _, _, err := s.Prepare(nil); !errors.Is(err, ErrNoWorkflow) {
		t.Fatalf("Prepare(nil) error = %v", err)
	}
}

func TestSeedForIsStable(t *testing.T) {
	if seedFor("run", "task", 1) != seedFor("run", "task", 1) {
		t.Fatalf("seedFor is not deterministic")
	}
	if seedFor("run", "task", 1) == seedFor("run", "task", 2) {
		t.Fatalf("seedFor ignores the attempt number")
	}
}
