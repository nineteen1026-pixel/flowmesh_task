package model

import (
	"sort"
	"time"

	"flowmesh/internal/state"
)

// TaskRun records the runtime history of one task inside a run.
type TaskRun struct {
	Name       string      `json:"name"`
	Type       string      `json:"type"`
	State      state.State `json:"state"`
	Batch      int         `json:"batch"`
	Attempts   int         `json:"attempts"`
	StartedAt  time.Time   `json:"started_at,omitempty"`
	FinishedAt time.Time   `json:"finished_at,omitempty"`
	Error      string      `json:"error,omitempty"`
	SkipReason string      `json:"skip_reason,omitempty"`
	Deps       []string    `json:"deps,omitempty"`
}

// Duration reports how long the task ran. It returns zero while the
// task has not started and while it has not finished.
func (t TaskRun) Duration() time.Duration {
	if t.StartedAt.IsZero() || t.FinishedAt.IsZero() {
		return 0
	}
	if t.FinishedAt.Before(t.StartedAt) {
		return 0
	}
	return t.FinishedAt.Sub(t.StartedAt)
}

// Clone returns a deep copy of the task run.
func (t TaskRun) Clone() TaskRun {
	out := t
	if len(t.Deps) > 0 {
		out.Deps = append([]string(nil), t.Deps...)
	}
	return out
}

// Counts summarises the task states of a run.
type Counts struct {
	Total     int `json:"total"`
	Pending   int `json:"pending"`
	Ready     int `json:"ready"`
	Running   int `json:"running"`
	Succeeded int `json:"succeeded"`
	Failed    int `json:"failed"`
	Skipped   int `json:"skipped"`
	Cancelled int `json:"cancelled"`
}

// Run is the runtime record of one workflow execution.
type Run struct {
	ID         string            `json:"id"`
	Workflow   string            `json:"workflow"`
	Version    string            `json:"version"`
	State      state.State       `json:"state"`
	CreatedAt  time.Time         `json:"created_at"`
	StartedAt  time.Time         `json:"started_at,omitempty"`
	FinishedAt time.Time         `json:"finished_at,omitempty"`
	Vars       map[string]string `json:"vars,omitempty"`
	Tasks      []TaskRun         `json:"tasks"`
	Error      string            `json:"error,omitempty"`
}

// NewRun builds a run record in the pending state.
func NewRun(id string, wf *Workflow, createdAt time.Time) *Run {
	run := &Run{
		ID:        id,
		State:     state.Pending,
		CreatedAt: createdAt,
		Vars:      make(map[string]string),
	}
	if wf != nil {
		run.Workflow = wf.Name
		run.Version = wf.Version
		run.Tasks = make([]TaskRun, 0, len(wf.Tasks))
		for _, task := range wf.Tasks {
			run.Tasks = append(run.Tasks, TaskRun{
				Name:  task.Name,
				Type:  task.Type,
				State: state.Pending,
				Deps:  append([]string(nil), task.Deps...),
			})
		}
	}
	return run
}

// TaskRun returns a pointer to the named task record so callers can
// update it in place.
func (r *Run) TaskRun(name string) (*TaskRun, bool) {
	if r == nil {
		return nil, false
	}
	for i := range r.Tasks {
		if r.Tasks[i].Name == name {
			return &r.Tasks[i], true
		}
	}
	return nil, false
}

// Counts summarises the task states of the run.
func (r *Run) Counts() Counts {
	var c Counts
	if r == nil {
		return c
	}
	c.Total = len(r.Tasks)
	for _, task := range r.Tasks {
		switch task.State {
		case state.Pending:
			c.Pending++
		case state.Ready:
			c.Ready++
		case state.Running:
			c.Running++
		case state.Succeeded:
			c.Succeeded++
		case state.Failed:
			c.Failed++
		case state.Skipped:
			c.Skipped++
		case state.Cancelled:
			c.Cancelled++
		}
	}
	return c
}

// Duration reports how long the run took, or zero when it is unfinished.
func (r *Run) Duration() time.Duration {
	if r == nil || r.StartedAt.IsZero() || r.FinishedAt.IsZero() {
		return 0
	}
	if r.FinishedAt.Before(r.StartedAt) {
		return 0
	}
	return r.FinishedAt.Sub(r.StartedAt)
}

// Terminal reports whether the run reached a final state.
func (r *Run) Terminal() bool {
	return r != nil && state.Terminal(r.State)
}

// Var reads a run variable.
func (r *Run) Var(key string) (string, bool) {
	if r == nil || r.Vars == nil {
		return "", false
	}
	value, ok := r.Vars[key]
	return value, ok
}

// SetVar writes a run variable, allocating the map when needed.
func (r *Run) SetVar(key, value string) {
	if r == nil {
		return
	}
	if r.Vars == nil {
		r.Vars = make(map[string]string)
	}
	r.Vars[key] = value
}

// VarNames lists the run variable keys in sorted order.
func (r *Run) VarNames() []string {
	if r == nil || len(r.Vars) == 0 {
		return nil
	}
	out := make([]string, 0, len(r.Vars))
	for key := range r.Vars {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

// Clone returns a deep copy of the run.
func (r *Run) Clone() *Run {
	if r == nil {
		return nil
	}
	out := *r
	if r.Vars != nil {
		out.Vars = make(map[string]string, len(r.Vars))
		for key, value := range r.Vars {
			out.Vars[key] = value
		}
	}
	out.Tasks = make([]TaskRun, 0, len(r.Tasks))
	for _, task := range r.Tasks {
		out.Tasks = append(out.Tasks, task.Clone())
	}
	return &out
}
