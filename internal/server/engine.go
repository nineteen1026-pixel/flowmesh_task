// Package server wires the flowmesh components together into a runnable
// engine: a scheduler, a run store, the read only HTTP API and the
// embedded operator front-end.
package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"flowmesh/internal/clock"
	"flowmesh/internal/dag"
	"flowmesh/internal/event"
	"flowmesh/internal/hook"
	"flowmesh/internal/httpapi"
	"flowmesh/internal/idgen"
	"flowmesh/internal/limits"
	"flowmesh/internal/logbuf"
	"flowmesh/internal/metrics"
	"flowmesh/internal/model"
	"flowmesh/internal/plan"
	"flowmesh/internal/registry"
	"flowmesh/internal/retry"
	"flowmesh/internal/schedule"
	"flowmesh/internal/state"
	"flowmesh/internal/store"
	"flowmesh/internal/webui"
)

// ErrNoWorkflow is returned when an engine is built without a workflow.
var ErrNoWorkflow = errors.New("server: workflow is required")

// ErrNoRegistry is returned when an engine is built without handlers.
var ErrNoRegistry = errors.New("server: handler registry is required")

// Default sizing of the engine components.
const (
	DefaultStoreCapacity = 64
	DefaultLogCapacity   = 1024
	DefaultEventBuffer   = 256
	DefaultMaxParallel   = 4
	DefaultAddr          = "127.0.0.1:8080"
)

// Options configures an Engine.
type Options struct {
	Workflow      *model.Workflow
	Registry      *registry.Registry
	Clock         clock.Clock
	MaxParallel   int
	StoreCapacity int
	LogCapacity   int
	Policy        retry.Policy
}

// Engine owns every long lived component of a flowmesh process.
type Engine struct {
	clock     clock.Clock
	workflow  *model.Workflow
	graph     *dag.Graph
	plan      *plan.Plan
	store     *store.Memory
	scheduler *schedule.Scheduler
	bus       *event.Bus
	logs      *logbuf.Ring
	met       *metrics.Registry
	api       *httpapi.API
}

// NewEngine validates the workflow, plans it and assembles the runtime.
func NewEngine(opts Options) (*Engine, error) {
	if opts.Workflow == nil {
		return nil, ErrNoWorkflow
	}
	if opts.Registry == nil {
		return nil, ErrNoRegistry
	}
	c := opts.Clock
	if c == nil {
		c = clock.System()
	}
	maxParallel := opts.MaxParallel
	if maxParallel < 1 {
		maxParallel = opts.Workflow.MaxParallel
	}
	if maxParallel < 1 {
		maxParallel = DefaultMaxParallel
	}
	storeCapacity := opts.StoreCapacity
	if storeCapacity < 1 {
		storeCapacity = DefaultStoreCapacity
	}
	logCapacity := opts.LogCapacity
	if logCapacity < 1 {
		logCapacity = DefaultLogCapacity
	}

	logs, err := logbuf.New(c, logCapacity)
	if err != nil {
		return nil, err
	}
	runs, err := store.NewMemory(storeCapacity)
	if err != nil {
		return nil, err
	}
	limiter, err := limits.New(maxParallel)
	if err != nil {
		return nil, err
	}
	ids, err := idgen.New("run", opts.Workflow.Name)
	if err != nil {
		return nil, err
	}
	bus := event.NewBus(c, DefaultEventBuffer)
	met := metrics.New()
	hooks := hook.NewChain()

	scheduler, err := schedule.New(schedule.Options{
		Clock:       c,
		Bus:         bus,
		Registry:    opts.Registry,
		Metrics:     met,
		Logs:        logs,
		Hooks:       hooks,
		Limiter:     limiter,
		IDs:         ids,
		Policy:      opts.Policy,
		MaxParallel: maxParallel,
	})
	if err != nil {
		return nil, err
	}

	graph, execPlan, err := scheduler.Prepare(opts.Workflow)
	if err != nil {
		return nil, err
	}

	static, err := webui.Handler()
	if err != nil {
		return nil, err
	}
	api, err := httpapi.New(httpapi.Config{
		Store:    runs,
		Metrics:  met,
		Logs:     logs,
		Workflow: opts.Workflow,
		Graph:    graph,
		Plan:     execPlan,
		Clock:    c,
		Static:   static,
	})
	if err != nil {
		return nil, err
	}

	return &Engine{
		clock:     c,
		workflow:  opts.Workflow,
		graph:     graph,
		plan:      execPlan,
		store:     runs,
		scheduler: scheduler,
		bus:       bus,
		logs:      logs,
		met:       met,
		api:       api,
	}, nil
}

// Workflow returns the loaded workflow definition.
func (e *Engine) Workflow() *model.Workflow { return e.workflow }

// Plan returns the execution plan of the loaded workflow.
func (e *Engine) Plan() *plan.Plan { return e.plan }

// Graph returns the dependency graph of the loaded workflow.
func (e *Engine) Graph() *dag.Graph { return e.graph }

// Store returns the run store.
func (e *Engine) Store() *store.Memory { return e.store }

// Metrics returns the metric registry.
func (e *Engine) Metrics() *metrics.Registry { return e.met }

// Logs returns the log ring.
func (e *Engine) Logs() *logbuf.Ring { return e.logs }

// Bus returns the event bus.
func (e *Engine) Bus() *event.Bus { return e.bus }

// Handler returns the HTTP handler combining API and front-end.
func (e *Engine) Handler() http.Handler { return e.api.Handler() }

// RunOnce executes the workflow a single time and stores the resulting
// run record.
func (e *Engine) RunOnce(ctx context.Context, vars map[string]string) (*model.Run, error) {
	run, err := e.scheduler.Run(ctx, e.workflow, vars)
	if err != nil {
		return nil, err
	}
	if saveErr := e.store.Save(run); saveErr != nil {
		return run, saveErr
	}
	return run, nil
}

// Report renders a human readable summary of a finished run.
func (e *Engine) Report(run *model.Run) string {
	if run == nil {
		return "<no run>"
	}
	var b strings.Builder
	counts := run.Counts()
	fmt.Fprintf(&b, "run %s  workflow=%s  state=%s  duration=%s\n",
		run.ID, run.Workflow, run.State, run.Duration())
	fmt.Fprintf(&b, "tasks: total=%d succeeded=%d failed=%d skipped=%d cancelled=%d\n",
		counts.Total, counts.Succeeded, counts.Failed, counts.Skipped, counts.Cancelled)

	for _, batch := range e.plan.Batches() {
		names := append([]string(nil), batch.Nodes...)
		sort.Strings(names)
		fmt.Fprintf(&b, "  batch %d:\n", batch.Index)
		for _, name := range names {
			tr, ok := run.TaskRun(name)
			if !ok {
				continue
			}
			fmt.Fprintf(&b, "    %-18s %-10s attempts=%d %s\n",
				tr.Name, tr.State, tr.Attempts, detail(tr))
		}
	}
	if run.Error != "" {
		fmt.Fprintf(&b, "error: %s\n", run.Error)
	}
	return b.String()
}

func detail(tr *model.TaskRun) string {
	switch {
	case tr.Error != "":
		return "error=" + tr.Error
	case tr.SkipReason != "":
		return "reason=" + tr.SkipReason
	case tr.State == state.Succeeded:
		return "took=" + tr.Duration().String()
	default:
		return ""
	}
}

// Serve runs the HTTP server until ctx is cancelled, then shuts it down
// gracefully.
func (e *Engine) Serve(ctx context.Context, addr string) error {
	if addr == "" {
		addr = DefaultAddr
	}
	srv := &http.Server{
		Addr:              addr,
		Handler:           e.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.ListenAndServe()
	}()

	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			return err
		}
		if err := <-errCh; err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}
