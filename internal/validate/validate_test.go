package validate

import (
	"errors"
	"strings"
	"testing"

	"flowmesh/internal/model"
)

func good() *model.Workflow {
	return &model.Workflow{
		Name:        "ingest",
		Version:     "1.0.0",
		MaxParallel: 2,
		Tasks: []model.Task{
			{Name: "a", Type: "extract"},
			{Name: "b", Type: "transform", Deps: []string{"a"}, When: `mode == "full"`},
			{Name: "c", Type: "load", Deps: []string{"b"}, MaxAttempts: 3, TimeoutMS: 1000},
		},
	}
}

func fields(issues []Issue) string {
	return strings.Join(Names(issues), ",")
}

func TestValidWorkflowPasses(t *testing.T) {
	if err := Workflow(good()); err != nil {
		t.Fatalf("Workflow() error: %v", err)
	}
	if issues := Collect(good(), DefaultLimits()); len(issues) != 0 {
		t.Fatalf("Collect() = %v", issues)
	}
}

func TestNilWorkflow(t *testing.T) {
	err := Workflow(nil)
	if err == nil {
		t.Fatalf("Workflow(nil) accepted")
	}
	var verr *Error
	if !errors.As(err, &verr) || len(verr.Issues) != 1 {
		t.Fatalf("error = %v", err)
	}
}

func TestHeaderIssues(t *testing.T) {
	wf := &model.Workflow{}
	issues := Collect(wf, DefaultLimits())
	got := fields(issues)
	for _, want := range []string{"name", "version", "max_parallel", "tasks"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing issue for %s in %s", want, got)
		}
	}
}

func TestHeaderBounds(t *testing.T) {
	wf := good()
	wf.Name = strings.Repeat("x", 100)
	wf.MaxParallel = 1000
	issues := Collect(wf, DefaultLimits())
	if !strings.Contains(fields(issues), "name") || !strings.Contains(fields(issues), "max_parallel") {
		t.Fatalf("issues = %v", issues)
	}

	tiny := Limits{MaxTasks: 1, MaxNameLen: 64, MaxParallel: 8, MaxAttempts: 4, MinTimeoutMS: 1, MaxTimeoutMS: 10, MaxDepsPerTask: 1}
	if err := WorkflowWithLimits(good(), tiny); err == nil {
		t.Fatalf("tight limits accepted a big workflow")
	}
}

func TestTaskIssues(t *testing.T) {
	wf := good()
	wf.Tasks = append(wf.Tasks, model.Task{Name: "a", Type: ""})
	wf.Tasks = append(wf.Tasks, model.Task{Name: "bad name!", Type: "x"})
	wf.Tasks = append(wf.Tasks, model.Task{Name: "", Type: "x"})
	wf.Tasks = append(wf.Tasks, model.Task{Name: "neg", Type: "x", MaxAttempts: -1})
	wf.Tasks = append(wf.Tasks, model.Task{Name: "toomany", Type: "x", MaxAttempts: 99})
	wf.Tasks = append(wf.Tasks, model.Task{Name: "slow", Type: "x", TimeoutMS: -5})
	wf.Tasks = append(wf.Tasks, model.Task{Name: "cond", Type: "x", When: "mode =="})

	issues := Collect(wf, DefaultLimits())
	joined := strings.Join(Names(issues), " ")
	for _, want := range []string{
		"tasks[3].name", "tasks[4].name", "tasks[5].name",
		"tasks[6].max_attempts", "tasks[7].max_attempts",
		"tasks[8].timeout_ms", "tasks[9].when",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("missing issue %s in %s", want, joined)
		}
	}
}

func TestDependencyIssues(t *testing.T) {
	wf := good()
	wf.Tasks = append(wf.Tasks, model.Task{Name: "d", Type: "x", Deps: []string{"missing"}})
	wf.Tasks = append(wf.Tasks, model.Task{Name: "e", Type: "x", Deps: []string{"e"}})
	wf.Tasks = append(wf.Tasks, model.Task{Name: "f", Type: "x", Deps: []string{"a", "a"}})
	wf.Tasks = append(wf.Tasks, model.Task{Name: "g", Type: "x", Deps: []string{" "}})

	joined := strings.Join(Names(Collect(wf, DefaultLimits())), " ")
	for _, want := range []string{"tasks[3].deps[0]", "tasks[4].deps[0]", "tasks[5].deps[1]", "tasks[6].deps[0]"} {
		if !strings.Contains(joined, want) {
			t.Errorf("missing issue %s in %s", want, joined)
		}
	}
}

func TestTooManyDeps(t *testing.T) {
	wf := good()
	limits := DefaultLimits()
	limits.MaxDepsPerTask = 1
	wf.Tasks = append(wf.Tasks, model.Task{Name: "d", Type: "x", Deps: []string{"a", "b"}})
	if !strings.Contains(strings.Join(Names(Collect(wf, limits)), " "), "tasks[3].deps") {
		t.Fatalf("dependency count limit was not enforced")
	}
}

func TestCycleIsReported(t *testing.T) {
	wf := &model.Workflow{
		Name:        "loop",
		Version:     "1",
		MaxParallel: 1,
		Tasks: []model.Task{
			{Name: "a", Type: "x", Deps: []string{"c"}},
			{Name: "b", Type: "x", Deps: []string{"a"}},
			{Name: "c", Type: "x", Deps: []string{"b"}},
		},
	}
	err := Workflow(wf)
	if err == nil {
		t.Fatalf("cycle was accepted")
	}
	if !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("error = %v, want a cycle report", err)
	}
}

func TestErrorMessage(t *testing.T) {
	err := Workflow(&model.Workflow{Name: "x", Version: "1", MaxParallel: 1})
	var verr *Error
	if !errors.As(err, &verr) {
		t.Fatalf("error = %v", err)
	}
	if verr.Workflow != "x" {
		t.Fatalf("Workflow = %q", verr.Workflow)
	}
	if !strings.Contains(verr.Error(), "tasks") {
		t.Fatalf("message = %s", verr.Error())
	}
	if got := (Issue{Field: "f", Message: "m"}).String(); got != "f: m" {
		t.Fatalf("Issue.String() = %q", got)
	}
}

func TestNamesDeduplicates(t *testing.T) {
	issues := []Issue{{Field: "b"}, {Field: "a"}, {Field: "b"}}
	got := Names(issues)
	if len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("Names() = %v", got)
	}
}
