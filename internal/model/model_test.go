package model

import (
	"reflect"
	"testing"
	"time"

	"flowmesh/internal/state"
)

func sampleWorkflow() *Workflow {
	return &Workflow{
		Name:        "ingest",
		Version:     "1.0.0",
		MaxParallel: 2,
		Tasks: []Task{
			{Name: "a", Type: "extract"},
			{Name: "b", Type: "transform", Deps: []string{"a"}},
			{Name: "c", Type: "load", Deps: []string{"b"}},
		},
	}
}

func TestWorkflowLookups(t *testing.T) {
	wf := sampleWorkflow()
	if wf.TaskCount() != 3 {
		t.Fatalf("TaskCount() = %d", wf.TaskCount())
	}
	task, ok := wf.Task("b")
	if !ok || task.Type != "transform" {
		t.Fatalf("Task(b) = %+v, %v", task, ok)
	}
	if _, ok := wf.Task("zz"); ok {
		t.Fatalf("Task(zz) reported true")
	}
	if !reflect.DeepEqual(wf.TaskNames(), []string{"a", "b", "c"}) {
		t.Fatalf("TaskNames() = %v", wf.TaskNames())
	}
	if !reflect.DeepEqual(wf.Types(), []string{"extract", "load", "transform"}) {
		t.Fatalf("Types() = %v", wf.Types())
	}
}

func TestNilWorkflowIsSafe(t *testing.T) {
	var wf *Workflow
	if wf.TaskCount() != 0 || wf.TaskNames() != nil || wf.Types() != nil || wf.Clone() != nil {
		t.Fatalf("nil workflow accessors are not safe")
	}
	if _, ok := wf.Task("a"); ok {
		t.Fatalf("Task on a nil workflow reported true")
	}
	g, err := wf.Graph()
	if err != nil || g.Len() != 0 {
		t.Fatalf("Graph on a nil workflow = %v, %v", g, err)
	}
}

func TestWorkflowCloneIsDeep(t *testing.T) {
	wf := sampleWorkflow()
	clone := wf.Clone()
	clone.Tasks[1].Deps[0] = "mutated"
	clone.Name = "other"
	if wf.Tasks[1].Deps[0] != "a" || wf.Name != "ingest" {
		t.Fatalf("Clone shared state with the original")
	}
}

func TestWorkflowGraph(t *testing.T) {
	g, err := sampleWorkflow().Graph()
	if err != nil {
		t.Fatalf("Graph error: %v", err)
	}
	if g.Len() != 3 || g.EdgeCount() != 2 {
		t.Fatalf("graph = %d nodes, %d edges", g.Len(), g.EdgeCount())
	}
	if !g.HasEdge("a", "b") || !g.HasEdge("b", "c") {
		t.Fatalf("graph edges are wrong")
	}
}

func TestWorkflowGraphRejectsDanglingDep(t *testing.T) {
	wf := &Workflow{Name: "x", Tasks: []Task{{Name: "a", Deps: []string{"missing"}}}}
	if _, err := wf.Graph(); err == nil {
		t.Fatalf("Graph accepted a dangling dependency")
	}
}

func TestNewRun(t *testing.T) {
	created := time.Unix(1700000000, 0).UTC()
	run := NewRun("run-1", sampleWorkflow(), created)
	if run.ID != "run-1" || run.Workflow != "ingest" || run.Version != "1.0.0" {
		t.Fatalf("run header = %+v", run)
	}
	if run.State != state.Pending || !run.CreatedAt.Equal(created) {
		t.Fatalf("run start state = %s at %s", run.State, run.CreatedAt)
	}
	if len(run.Tasks) != 3 {
		t.Fatalf("run has %d tasks", len(run.Tasks))
	}
	for _, task := range run.Tasks {
		if task.State != state.Pending {
			t.Fatalf("task %s starts as %s", task.Name, task.State)
		}
	}
	if run.Tasks[1].Deps[0] != "a" {
		t.Fatalf("task deps were not copied")
	}
}

func TestNewRunWithoutWorkflow(t *testing.T) {
	run := NewRun("run-1", nil, time.Time{})
	if len(run.Tasks) != 0 || run.Workflow != "" {
		t.Fatalf("run = %+v", run)
	}
}

func TestRunTaskPointerIsMutable(t *testing.T) {
	run := NewRun("run-1", sampleWorkflow(), time.Time{})
	tr, ok := run.TaskRun("b")
	if !ok {
		t.Fatalf("TaskRun(b) not found")
	}
	tr.State = state.Succeeded
	if run.Tasks[1].State != state.Succeeded {
		t.Fatalf("TaskRun did not return a pointer into the run")
	}
	if _, ok := run.TaskRun("zz"); ok {
		t.Fatalf("TaskRun(zz) reported true")
	}
}

func TestCounts(t *testing.T) {
	run := NewRun("run-1", sampleWorkflow(), time.Time{})
	run.Tasks[0].State = state.Succeeded
	run.Tasks[1].State = state.Failed
	run.Tasks[2].State = state.Skipped
	counts := run.Counts()
	if counts.Total != 3 || counts.Succeeded != 1 || counts.Failed != 1 || counts.Skipped != 1 {
		t.Fatalf("Counts() = %+v", counts)
	}
	var nilRun *Run
	if nilRun.Counts().Total != 0 {
		t.Fatalf("Counts on a nil run is not empty")
	}
}

func TestDurations(t *testing.T) {
	start := time.Unix(1700000000, 0).UTC()
	run := NewRun("run-1", sampleWorkflow(), start)
	if run.Duration() != 0 {
		t.Fatalf("unfinished run has a duration")
	}
	run.StartedAt = start
	run.FinishedAt = start.Add(3 * time.Second)
	if run.Duration() != 3*time.Second {
		t.Fatalf("Duration() = %s", run.Duration())
	}
	run.FinishedAt = start.Add(-time.Second)
	if run.Duration() != 0 {
		t.Fatalf("a finish before the start should report zero")
	}

	task := TaskRun{StartedAt: start, FinishedAt: start.Add(time.Second)}
	if task.Duration() != time.Second {
		t.Fatalf("task Duration() = %s", task.Duration())
	}
	if (TaskRun{}).Duration() != 0 {
		t.Fatalf("empty task has a duration")
	}
	if (TaskRun{StartedAt: start, FinishedAt: start.Add(-time.Second)}).Duration() != 0 {
		t.Fatalf("inverted task duration is not zero")
	}
}

func TestVars(t *testing.T) {
	run := NewRun("run-1", sampleWorkflow(), time.Time{})
	run.SetVar("mode", "full")
	run.SetVar("tenant", "acme")
	if value, ok := run.Var("mode"); !ok || value != "full" {
		t.Fatalf("Var(mode) = %q, %v", value, ok)
	}
	if _, ok := run.Var("nope"); ok {
		t.Fatalf("Var(nope) reported true")
	}
	if !reflect.DeepEqual(run.VarNames(), []string{"mode", "tenant"}) {
		t.Fatalf("VarNames() = %v", run.VarNames())
	}
	empty := &Run{}
	empty.SetVar("k", "v")
	if value, _ := empty.Var("k"); value != "v" {
		t.Fatalf("SetVar did not allocate the map")
	}
}

func TestConditionVars(t *testing.T) {
	// The condition mixes caller-supplied variables (mode, dry-run) with
	// variables the execution engine injects automatically (state.a,
	// run.id, output.b). Only the caller-supplied ones may appear.
	wf := &Workflow{
		Name:        "ingest",
		Version:     "1.0.0",
		MaxParallel: 2,
		Tasks: []Task{
			{Name: "a", Type: "extract"},
			{Name: "b", Type: "transform", Deps: []string{"a"},
				When: `mode == "full" && dry-run != "true" && state.a == "succeeded" && run.id != "" && output.b != ""`},
			{Name: "c", Type: "load", Deps: []string{"b"},
				When: `mode == "incremental"`},
		},
	}
	got := wf.ConditionVars()
	want := []string{"dry-run", "mode"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ConditionVars() = %v, want %v", got, want)
	}

	// A condition that reads only engine-injected variables yields nil,
	// since the caller has nothing to supply.
	engineOnly := &Workflow{
		Name:        "ingest",
		Version:     "1.0.0",
		MaxParallel: 2,
		Tasks: []Task{
			{Name: "a", Type: "extract"},
			{Name: "b", Type: "transform", Deps: []string{"a"}, When: `state.a == "succeeded"`},
		},
	}
	if got := engineOnly.ConditionVars(); got != nil {
		t.Fatalf("ConditionVars() = %v, want nil when only engine vars are referenced", got)
	}

	// A nil workflow is safe.
	var nilWf *Workflow
	if got := nilWf.ConditionVars(); got != nil {
		t.Fatalf("ConditionVars on a nil workflow = %v, want nil", got)
	}
}

func TestRunCloneIsDeep(t *testing.T) {
	run := NewRun("run-1", sampleWorkflow(), time.Time{})
	run.SetVar("mode", "full")
	clone := run.Clone()
	clone.Tasks[0].State = state.Failed
	clone.SetVar("mode", "incremental")
	clone.Tasks[1].Deps[0] = "mutated"

	if run.Tasks[0].State != state.Pending {
		t.Fatalf("Clone shared the task slice")
	}
	if value, _ := run.Var("mode"); value != "full" {
		t.Fatalf("Clone shared the variable map")
	}
	if run.Tasks[1].Deps[0] != "a" {
		t.Fatalf("Clone shared the dependency slice")
	}
	var nilRun *Run
	if nilRun.Clone() != nil {
		t.Fatalf("Clone of a nil run is not nil")
	}
}

func TestTerminal(t *testing.T) {
	run := NewRun("run-1", sampleWorkflow(), time.Time{})
	if run.Terminal() {
		t.Fatalf("a pending run is terminal")
	}
	run.State = state.Succeeded
	if !run.Terminal() {
		t.Fatalf("a succeeded run is not terminal")
	}
}
