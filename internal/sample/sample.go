// Package sample provides the built-in demonstration workflow and the
// deterministic handlers that execute it. It gives the binary something
// meaningful to run without any external dependency.
package sample

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"flowmesh/internal/clock"
	"flowmesh/internal/model"
	"flowmesh/internal/registry"
)

// WorkflowName is the name of the built-in demonstration workflow.
const WorkflowName = "daily-ingest"

// Vars returns the default run variables the demonstration workflow
// expects. The `mode` variable drives the conditional branches.
func Vars() map[string]string {
	return map[string]string{
		"mode":    "full",
		"tenant":  "acme",
		"dry-run": "false",
	}
}

// Workflow returns the built-in demonstration workflow: a small ingest
// pipeline with fan-out, fan-in, a conditional branch, a flaky
// verification step and a critical load step.
func Workflow() *model.Workflow {
	return &model.Workflow{
		Name:        WorkflowName,
		Version:     "1.4.0",
		MaxParallel: 4,
		Tasks: []model.Task{
			{Name: "fetch-config", Type: "extract", TimeoutMS: 2000},
			{Name: "fetch-users", Type: "extract", TimeoutMS: 2000},
			{Name: "fetch-orders", Type: "extract", TimeoutMS: 2000},
			{
				Name:      "normalize-users",
				Type:      "transform",
				Deps:      []string{"fetch-users", "fetch-config"},
				TimeoutMS: 2000,
			},
			{
				Name:      "normalize-orders",
				Type:      "transform",
				Deps:      []string{"fetch-orders", "fetch-config"},
				TimeoutMS: 2000,
			},
			{
				Name: "archive-raw",
				Type: "load",
				Deps: []string{"fetch-users", "fetch-orders"},
				When: `mode == "incremental"`,
			},
			{
				Name:      "join-datasets",
				Type:      "transform",
				Deps:      []string{"normalize-users", "normalize-orders"},
				TimeoutMS: 4000,
			},
			{
				Name:        "quality-gate",
				Type:        "verify",
				Deps:        []string{"join-datasets"},
				MaxAttempts: 3,
				TimeoutMS:   2000,
			},
			{
				Name: "refresh-cache",
				Type: "load",
				Deps: []string{"join-datasets"},
				When: `mode == "full" && dry-run != "true"`,
			},
			{
				Name:      "load-warehouse",
				Type:      "load",
				Deps:      []string{"quality-gate"},
				Critical:  true,
				TimeoutMS: 4000,
			},
			{
				Name: "notify",
				Type: "notify",
				Deps: []string{"load-warehouse"},
			},
		},
	}
}

// latency is the simulated duration of one attempt per task type.
var latency = map[string]time.Duration{
	"extract":   2 * time.Millisecond,
	"transform": 3 * time.Millisecond,
	"verify":    1 * time.Millisecond,
	"load":      2 * time.Millisecond,
	"notify":    1 * time.Millisecond,
}

// Kinds lists the task types the demonstration handlers implement. The
// names match the Type values declared by Workflow() so every declared task
// resolves to a real handler.
func Kinds() []string {
	return []string{"extract", "load", "notify", "transform", "verify"}
}

// Table builds the handler table of the demonstration workflow, keyed by
// task type. Every handler is deterministic so repeated runs produce the
// same result.
func Table(c clock.Clock) registry.Table {
	if c == nil {
		c = clock.System()
	}
	shared := newFlaky(1)
	table := make(registry.Table, len(Kinds()))
	for _, kind := range Kinds() {
		table[kind] = handlerFor(c, kind, shared)
	}
	return table
}

// handlerFor builds the handler of a single task type.
func handlerFor(c clock.Clock, kind string, shared *flaky) registry.Handler {
	switch kind {
	case "extract":
		return registry.HandlerFunc(func(ctx context.Context, task model.Task, attempt int) (registry.Result, error) {
			return work(ctx, c, task, "extract", fmt.Sprintf("%d rows", rows(task.Name)))
		})
	case "transform":
		return registry.HandlerFunc(func(ctx context.Context, task model.Task, attempt int) (registry.Result, error) {
			return work(ctx, c, task, "transform", fmt.Sprintf("%d rows", rows(task.Name)/2))
		})
	case "load":
		return registry.HandlerFunc(func(ctx context.Context, task model.Task, attempt int) (registry.Result, error) {
			return work(ctx, c, task, "load", fmt.Sprintf("%d rows", rows(task.Name)/3))
		})
	case "notify":
		return registry.HandlerFunc(func(ctx context.Context, task model.Task, attempt int) (registry.Result, error) {
			return work(ctx, c, task, "notify", "1 message")
		})
	case "verify":
		return registry.HandlerFunc(func(ctx context.Context, task model.Task, attempt int) (registry.Result, error) {
			if shared.shouldFail(task.Name) {
				return registry.Result{}, fmt.Errorf("sample: %s checksum mismatch on attempt %d", task.Name, attempt)
			}
			return work(ctx, c, task, "verify", "checksum ok")
		})
	}
	return nil
}

// Registry builds the handler registry used by the demonstration workflow,
// with a no-op fallback for types the demonstration does not know.
func Registry(c clock.Clock) *registry.Registry {
	reg := registry.New()
	_ = reg.RegisterTable(Table(c))
	reg.SetDefault(registry.HandlerFunc(
		func(ctx context.Context, task model.Task, attempt int) (registry.Result, error) {
			return registry.Result{Note: "no-op handler for type " + task.Type}, nil
		}))
	return reg
}

// work simulates one unit of deterministic work.
func work(ctx context.Context, c clock.Clock, task model.Task, kind, output string) (registry.Result, error) {
	if err := ctx.Err(); err != nil {
		return registry.Result{}, err
	}
	if d, ok := latency[kind]; ok && d > 0 {
		c.Sleep(d)
	}
	return registry.Result{
		Output: output,
		Note:   fmt.Sprintf("%s produced %s", task.Name, output),
	}, nil
}

// rows derives a stable synthetic row count from a task name so that
// outputs look realistic without any randomness.
func rows(name string) int {
	total := 0
	for i := 0; i < len(name); i++ {
		total += int(name[i])
	}
	return 1000 + total*7
}

// flaky makes a task fail a fixed number of times before succeeding,
// which exercises the retry path in a reproducible way.
type flaky struct {
	mu       sync.Mutex
	failures int
	seen     map[string]int
}

func newFlaky(failures int) *flaky {
	return &flaky{failures: failures, seen: make(map[string]int)}
}

func (f *flaky) shouldFail(name string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seen[name]++
	return f.seen[name] <= f.failures
}

// Describe renders a short human readable summary of the workflow shape.
func Describe(wf *model.Workflow) string {
	if wf == nil {
		return "<no workflow>"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s v%s (%d tasks, max parallel %d)",
		wf.Name, wf.Version, len(wf.Tasks), wf.MaxParallel)
	if types := wf.Types(); len(types) > 0 {
		fmt.Fprintf(&b, " types: %s", strings.Join(types, ", "))
	}
	return b.String()
}
