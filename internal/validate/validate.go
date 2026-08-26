// Package validate checks workflow definitions before they are turned
// into an execution plan. It reports every problem it finds instead of
// stopping at the first one.
package validate

import (
	"fmt"
	"sort"
	"strings"

	"flowmesh/internal/dag"
	"flowmesh/internal/expr"
	"flowmesh/internal/model"
)

// Limits bounds the numeric fields of a workflow definition.
type Limits struct {
	MaxTasks       int
	MaxNameLen     int
	MaxParallel    int
	MaxAttempts    int
	MaxTimeoutMS   int
	MinTimeoutMS   int
	MaxDepsPerTask int
}

// DefaultLimits returns the bounds used when none are supplied.
func DefaultLimits() Limits {
	return Limits{
		MaxTasks:       512,
		MaxNameLen:     64,
		MaxParallel:    64,
		MaxAttempts:    10,
		MaxTimeoutMS:   3600000,
		MinTimeoutMS:   1,
		MaxDepsPerTask: 32,
	}
}

// Issue is a single validation problem.
type Issue struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

func (i Issue) String() string { return i.Field + ": " + i.Message }

// Error aggregates every issue found in one definition.
type Error struct {
	Workflow string
	Issues   []Issue
}

func (e *Error) Error() string {
	parts := make([]string, 0, len(e.Issues))
	for _, issue := range e.Issues {
		parts = append(parts, issue.String())
	}
	return fmt.Sprintf("validate: workflow %q has %d issue(s): %s",
		e.Workflow, len(e.Issues), strings.Join(parts, "; "))
}

// Workflow validates a definition using the default limits.
func Workflow(wf *model.Workflow) error { return WorkflowWithLimits(wf, DefaultLimits()) }

// WorkflowWithLimits validates a definition against explicit limits.
func WorkflowWithLimits(wf *model.Workflow, limits Limits) error {
	issues := Collect(wf, limits)
	if len(issues) == 0 {
		return nil
	}
	name := ""
	if wf != nil {
		name = wf.Name
	}
	return &Error{Workflow: name, Issues: issues}
}

// Vars checks that a set of run variables covers every variable the task
// conditions of the workflow read. It returns nil when nothing is missing,
// so callers can branch on the error alone without inspecting the issues.
func Vars(wf *model.Workflow, vars map[string]string) error {
	issues := CollectVars(wf, vars)
	if len(issues) == 0 {
		return nil
	}
	name := ""
	if wf != nil {
		name = wf.Name
	}
	return &Error{Workflow: name, Issues: issues}
}

// CollectVars returns one issue per condition variable that vars does not
// define. It returns nil when every required variable is present.
func CollectVars(wf *model.Workflow, vars map[string]string) []Issue {
	var issues []Issue
	for _, name := range wf.ConditionVars() {
		if _, ok := vars[name]; ok {
			continue
		}
		issues = append(issues, Issue{
			Field:   "vars." + name,
			Message: fmt.Sprintf("condition variable %q is not defined by the run", name),
		})
	}
	if len(issues) == 0 {
		return nil
	}
	return issues
}

// Collect returns every issue found in a definition.
func Collect(wf *model.Workflow, limits Limits) []Issue {
	var issues []Issue
	if wf == nil {
		return []Issue{{Field: "workflow", Message: "definition is nil"}}
	}
	issues = append(issues, checkHeader(wf, limits)...)
	issues = append(issues, checkTasks(wf, limits)...)
	issues = append(issues, checkGraph(wf)...)
	return issues
}

func checkHeader(wf *model.Workflow, limits Limits) []Issue {
	var issues []Issue
	if strings.TrimSpace(wf.Name) == "" {
		issues = append(issues, Issue{Field: "name", Message: "must not be empty"})
	} else if len(wf.Name) > limits.MaxNameLen {
		issues = append(issues, Issue{
			Field:   "name",
			Message: fmt.Sprintf("must be at most %d characters", limits.MaxNameLen),
		})
	}
	if strings.TrimSpace(wf.Version) == "" {
		issues = append(issues, Issue{Field: "version", Message: "must not be empty"})
	}
	if wf.MaxParallel < 1 {
		issues = append(issues, Issue{Field: "max_parallel", Message: "must be >= 1"})
	} else if wf.MaxParallel > limits.MaxParallel {
		issues = append(issues, Issue{
			Field:   "max_parallel",
			Message: fmt.Sprintf("must be at most %d", limits.MaxParallel),
		})
	}
	if len(wf.Tasks) == 0 {
		issues = append(issues, Issue{Field: "tasks", Message: "must declare at least one task"})
	} else if len(wf.Tasks) > limits.MaxTasks {
		issues = append(issues, Issue{
			Field:   "tasks",
			Message: fmt.Sprintf("must declare at most %d tasks", limits.MaxTasks),
		})
	}
	return issues
}

func checkTasks(wf *model.Workflow, limits Limits) []Issue {
	var issues []Issue
	seen := make(map[string]int, len(wf.Tasks))
	for i, task := range wf.Tasks {
		field := fmt.Sprintf("tasks[%d]", i)
		name := strings.TrimSpace(task.Name)
		switch {
		case name == "":
			issues = append(issues, Issue{Field: field + ".name", Message: "must not be empty"})
		case len(name) > limits.MaxNameLen:
			issues = append(issues, Issue{
				Field:   field + ".name",
				Message: fmt.Sprintf("must be at most %d characters", limits.MaxNameLen),
			})
		case !validIdent(name):
			issues = append(issues, Issue{
				Field:   field + ".name",
				Message: "must contain only letters, digits, '_', '-' or '.'",
			})
		}
		if name != "" {
			if prev, ok := seen[name]; ok {
				issues = append(issues, Issue{
					Field:   field + ".name",
					Message: fmt.Sprintf("duplicate of tasks[%d].name", prev),
				})
			} else {
				seen[name] = i
			}
		}
		if strings.TrimSpace(task.Type) == "" {
			issues = append(issues, Issue{Field: field + ".type", Message: "must not be empty"})
		}
		if task.MaxAttempts < 0 {
			issues = append(issues, Issue{Field: field + ".max_attempts", Message: "must be >= 0"})
		} else if task.MaxAttempts > limits.MaxAttempts {
			issues = append(issues, Issue{
				Field:   field + ".max_attempts",
				Message: fmt.Sprintf("must be at most %d", limits.MaxAttempts),
			})
		}
		if task.TimeoutMS != 0 {
			if task.TimeoutMS < limits.MinTimeoutMS || task.TimeoutMS > limits.MaxTimeoutMS {
				issues = append(issues, Issue{
					Field: field + ".timeout_ms",
					Message: fmt.Sprintf("must be 0 or within [%d,%d]",
						limits.MinTimeoutMS, limits.MaxTimeoutMS),
				})
			}
		}
		if len(task.Deps) > limits.MaxDepsPerTask {
			issues = append(issues, Issue{
				Field:   field + ".deps",
				Message: fmt.Sprintf("must declare at most %d dependencies", limits.MaxDepsPerTask),
			})
		}
		issues = append(issues, checkDeps(wf, task, field)...)
		if err := expr.Check(task.When); err != nil {
			issues = append(issues, Issue{Field: field + ".when", Message: err.Error()})
		}
	}
	return issues
}

func checkDeps(wf *model.Workflow, task model.Task, field string) []Issue {
	var issues []Issue
	seen := make(map[string]bool, len(task.Deps))
	for j, dep := range task.Deps {
		depField := fmt.Sprintf("%s.deps[%d]", field, j)
		if strings.TrimSpace(dep) == "" {
			issues = append(issues, Issue{Field: depField, Message: "must not be empty"})
			continue
		}
		if dep == task.Name {
			issues = append(issues, Issue{Field: depField, Message: "task depends on itself"})
			continue
		}
		if seen[dep] {
			issues = append(issues, Issue{
				Field:   depField,
				Message: fmt.Sprintf("duplicate dependency %q", dep),
			})
			continue
		}
		seen[dep] = true
		if _, ok := wf.Task(dep); !ok {
			issues = append(issues, Issue{
				Field:   depField,
				Message: fmt.Sprintf("dangling dependency %q", dep),
			})
		}
	}
	return issues
}

func checkGraph(wf *model.Workflow) []Issue {
	g, err := wf.Graph()
	if err != nil {
		// Graph construction only fails on problems already reported by
		// the task and dependency checks.
		return nil
	}
	cycle := g.FindCycle()
	if cycle == nil {
		return nil
	}
	return []Issue{{Field: "tasks", Message: (&dag.CycleError{Path: cycle}).Error()}}
}

// Names returns the sorted list of fields that carry at least one issue.
func Names(issues []Issue) []string {
	seen := make(map[string]bool, len(issues))
	out := make([]string, 0, len(issues))
	for _, issue := range issues {
		if seen[issue.Field] {
			continue
		}
		seen[issue.Field] = true
		out = append(out, issue.Field)
	}
	sort.Strings(out)
	return out
}

func validIdent(name string) bool {
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z':
		case c >= 'A' && c <= 'Z':
		case c >= '0' && c <= '9':
		case c == '_' || c == '-' || c == '.':
		default:
			return false
		}
	}
	return len(name) > 0
}
