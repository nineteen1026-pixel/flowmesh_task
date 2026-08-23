// Package model holds the plain data types shared by the rest of
// flowmesh: workflow definitions and the runtime records produced when a
// definition is executed.
package model

import (
	"sort"
	"strings"

	"flowmesh/internal/dag"
	"flowmesh/internal/expr"
)

// Task is a single unit of work inside a workflow definition.
type Task struct {
	// Name uniquely identifies the task inside its workflow.
	Name string `json:"name"`
	// Type selects the handler used to execute the task.
	Type string `json:"type"`
	// Deps lists the tasks that must finish before this one starts.
	Deps []string `json:"deps,omitempty"`
	// When is an optional condition expression; an empty condition
	// always evaluates to true.
	When string `json:"when,omitempty"`
	// MaxAttempts caps how many times the task may run. Zero means the
	// workflow default applies.
	MaxAttempts int `json:"max_attempts,omitempty"`
	// TimeoutMS bounds a single attempt in milliseconds. Zero disables
	// the per task timeout.
	TimeoutMS int `json:"timeout_ms,omitempty"`
	// Critical marks a task whose failure cancels the whole run.
	Critical bool `json:"critical,omitempty"`
}

// Clone returns a deep copy of the task.
func (t Task) Clone() Task {
	out := t
	if len(t.Deps) > 0 {
		out.Deps = append([]string(nil), t.Deps...)
	}
	return out
}

// Workflow is a named collection of tasks and their dependencies.
type Workflow struct {
	Name        string `json:"name"`
	Version     string `json:"version"`
	MaxParallel int    `json:"max_parallel"`
	Tasks       []Task `json:"tasks"`
}

// TaskCount reports how many tasks the workflow declares.
func (w *Workflow) TaskCount() int {
	if w == nil {
		return 0
	}
	return len(w.Tasks)
}

// Task looks a task up by name.
func (w *Workflow) Task(name string) (Task, bool) {
	if w == nil {
		return Task{}, false
	}
	for _, task := range w.Tasks {
		if task.Name == name {
			return task, true
		}
	}
	return Task{}, false
}

// TaskNames lists task names in declaration order.
func (w *Workflow) TaskNames() []string {
	if w == nil {
		return nil
	}
	out := make([]string, 0, len(w.Tasks))
	for _, task := range w.Tasks {
		out = append(out, task.Name)
	}
	return out
}

// Types lists the distinct handler types referenced by the workflow,
// sorted alphabetically.
func (w *Workflow) Types() []string {
	if w == nil {
		return nil
	}
	seen := make(map[string]bool, len(w.Tasks))
	var out []string
	for _, task := range w.Tasks {
		kind := strings.TrimSpace(task.Type)
		if kind == "" || seen[kind] {
			continue
		}
		seen[kind] = true
		out = append(out, kind)
	}
	sort.Strings(out)
	return out
}

// ConditionVars lists, sorted and deduplicated, the run variables the task
// conditions of the workflow read. Names the scheduler injects itself are
// left out because a run does not have to declare them.
func (w *Workflow) ConditionVars() []string {
	if w == nil {
		return nil
	}
	seen := make(map[string]bool)
	var out []string
	for _, task := range w.Tasks {
		if task.When == "" {
			continue
		}
		names, err := expr.Variables(task.When)
		if err != nil {
			continue
		}
		for _, name := range names {
			if seen[name] || injected(name) {
				continue
			}
			seen[name] = true
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

// injected reports whether the scheduler puts name into the condition
// environment on its own.
func injected(name string) bool {
	return name == "run.id" || name == "run.workflow" || strings.HasPrefix(name, "state.")
}

// Clone returns a deep copy of the workflow.
func (w *Workflow) Clone() *Workflow {
	if w == nil {
		return nil
	}
	out := &Workflow{Name: w.Name, Version: w.Version, MaxParallel: w.MaxParallel}
	out.Tasks = make([]Task, 0, len(w.Tasks))
	for _, task := range w.Tasks {
		out.Tasks = append(out.Tasks, task.Clone())
	}
	return out
}

// Graph builds the dependency graph of the workflow. Every dependency
// must reference a declared task.
func (w *Workflow) Graph() (*dag.Graph, error) {
	g := dag.New()
	if w == nil {
		return g, nil
	}
	for _, task := range w.Tasks {
		if err := g.AddNode(task.Name); err != nil {
			return nil, err
		}
	}
	for _, task := range w.Tasks {
		for _, dep := range task.Deps {
			if err := g.AddEdge(dep, task.Name); err != nil {
				return nil, err
			}
		}
	}
	return g, nil
}
