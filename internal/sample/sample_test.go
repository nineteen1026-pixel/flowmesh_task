package sample

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"flowmesh/internal/clock"
	"flowmesh/internal/model"
	"flowmesh/internal/plan"
	"flowmesh/internal/registry"
	"flowmesh/internal/validate"
)

func TestWorkflowIsValid(t *testing.T) {
	wf := Workflow()
	if err := validate.Workflow(wf); err != nil {
		t.Fatalf("the built-in workflow is invalid: %v", err)
	}
	if wf.Name != WorkflowName {
		t.Fatalf("name = %q", wf.Name)
	}
	if wf.MaxParallel < 1 {
		t.Fatalf("MaxParallel = %d", wf.MaxParallel)
	}
}

func TestWorkflowShape(t *testing.T) {
	g, err := Workflow().Graph()
	if err != nil {
		t.Fatalf("Graph error: %v", err)
	}
	if !g.Acyclic() {
		t.Fatalf("the built-in workflow contains a cycle")
	}
	p, err := plan.Build(g)
	if err != nil {
		t.Fatalf("plan.Build error: %v", err)
	}
	if p.BatchCount() < 3 {
		t.Fatalf("the demonstration plan is too shallow: %d batches", p.BatchCount())
	}
	if p.Width() < 2 {
		t.Fatalf("the demonstration plan has no fan-out: width %d", p.Width())
	}
}

func TestEveryTaskTypeHasAHandler(t *testing.T) {
	reg := Registry(clock.NewFake())
	if missing := reg.Missing(Workflow()); len(missing) != 0 {
		t.Fatalf("missing handlers: %v", missing)
	}
	for _, kind := range Workflow().Types() {
		if _, err := reg.Lookup(kind); err != nil {
			t.Errorf("Lookup(%s) error: %v", kind, err)
		}
	}
}

// TestKindsMatchDeclaredTypes guards against the workflow declaring one type
// name (e.g. "notify") while Kinds()/Table() build a different one (e.g.
// "notification"). When the two disagree the declared task silently falls
// through to the no-op default handler at run time.
func TestKindsMatchDeclaredTypes(t *testing.T) {
	declared := Workflow().Types()
	if !reflect.DeepEqual(declared, Kinds()) {
		t.Fatalf("workflow declares %v but Kinds() returns %v; they must agree", declared, Kinds())
	}
}

// TestEveryDeclaredTypeResolvesWithoutDefault rebuilds the registry from
// Table() without the no-op default handler, so a missing type is not masked.
// Every type declared by the workflow must resolve to a real handler rather
// than falling through to the no-op default. The verify handler is allowed to
// return an error on the first attempt (it is intentionally flaky to exercise
// retries); what matters is that it resolves and is not the no-op sentinel.
func TestEveryDeclaredTypeResolvesWithoutDefault(t *testing.T) {
	reg := registry.New()
	if err := reg.RegisterTable(Table(clock.NewFake())); err != nil {
		t.Fatalf("RegisterTable error: %v", err)
	}
	for _, kind := range Workflow().Types() {
		handler, err := reg.Lookup(kind)
		if err != nil {
			t.Fatalf("Lookup(%s) error without default: %v", kind, err)
		}
		res, _ := handler.Execute(context.Background(), model.Task{Name: kind, Type: kind}, 1)
		if strings.Contains(res.Note, "no-op handler for type") {
			t.Fatalf("type %s resolved to the no-op default (Note=%q) — no real handler registered", kind, res.Note)
		}
	}
}

// TestNotifyHandlerIsRegistered pins the specific failure: the workflow
// declares "notify", and the real notify handler must be reachable (it sleeps
// ~1ms and reports "1 message"), not the no-op fallback.
func TestNotifyHandlerIsRegistered(t *testing.T) {
	reg := Registry(clock.NewFake())
	handler, err := reg.Lookup("notify")
	if err != nil {
		t.Fatalf("Lookup(notify) error: %v", err)
	}
	task := model.Task{Name: "notify", Type: "notify"}
	res, err := handler.Execute(context.Background(), task, 1)
	if err != nil {
		t.Fatalf("Execute error: %v", err)
	}
	if strings.Contains(res.Note, "no-op handler for type") {
		t.Fatalf("notify fell through to the no-op default (Note=%q)", res.Note)
	}
	if !strings.Contains(res.Note, "notify produced 1 message") {
		t.Fatalf("notify handler output = %q, want it to produce 1 message", res.Note)
	}
}

func TestHandlersAreDeterministic(t *testing.T) {
	reg := Registry(clock.NewFake())
	handler, err := reg.Lookup("extract")
	if err != nil {
		t.Fatalf("Lookup error: %v", err)
	}
	task := model.Task{Name: "fetch-users", Type: "extract"}
	first, err := handler.Execute(context.Background(), task, 1)
	if err != nil {
		t.Fatalf("Execute error: %v", err)
	}
	second, err := handler.Execute(context.Background(), task, 2)
	if err != nil {
		t.Fatalf("Execute error: %v", err)
	}
	if first.Output != second.Output {
		t.Fatalf("outputs differ across runs: %q vs %q", first.Output, second.Output)
	}
	if first.Output == "" || !strings.Contains(first.Note, "fetch-users") {
		t.Fatalf("result = %+v", first)
	}
}

func TestVerifyHandlerFailsOnce(t *testing.T) {
	reg := Registry(clock.NewFake())
	handler, err := reg.Lookup("verify")
	if err != nil {
		t.Fatalf("Lookup error: %v", err)
	}
	task := model.Task{Name: "quality-gate", Type: "verify"}
	if _, err := handler.Execute(context.Background(), task, 1); err == nil {
		t.Fatalf("the first attempt should fail")
	}
	if _, err := handler.Execute(context.Background(), task, 2); err != nil {
		t.Fatalf("the second attempt should succeed, got %v", err)
	}
}

func TestHandlerHonoursCancellation(t *testing.T) {
	reg := Registry(clock.NewFake())
	handler, _ := reg.Lookup("extract")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := handler.Execute(ctx, model.Task{Name: "x", Type: "extract"}, 1); err == nil {
		t.Fatalf("a cancelled context was ignored")
	}
}

func TestDefaultHandlerCoversUnknownTypes(t *testing.T) {
	reg := Registry(nil)
	handler, err := reg.Lookup("something-else")
	if err != nil {
		t.Fatalf("Lookup error: %v", err)
	}
	result, err := handler.Execute(context.Background(), model.Task{Name: "x", Type: "something-else"}, 1)
	if err != nil {
		t.Fatalf("Execute error: %v", err)
	}
	if !strings.Contains(result.Note, "something-else") {
		t.Fatalf("default handler note = %q", result.Note)
	}
}

func TestVarsDriveTheConditionalBranches(t *testing.T) {
	vars := Vars()
	if vars["mode"] != "full" {
		t.Fatalf("mode = %q", vars["mode"])
	}
	wf := Workflow()
	conditional := 0
	for _, task := range wf.Tasks {
		if task.When != "" {
			conditional++
		}
	}
	if conditional < 2 {
		t.Fatalf("the demonstration workflow has %d conditional tasks", conditional)
	}
}

func TestDescribe(t *testing.T) {
	got := Describe(Workflow())
	for _, want := range []string{WorkflowName, "tasks", "extract"} {
		if !strings.Contains(got, want) {
			t.Errorf("Describe() = %q, missing %q", got, want)
		}
	}
	if Describe(nil) != "<no workflow>" {
		t.Fatalf("Describe(nil) = %q", Describe(nil))
	}
}

func TestRowsIsStable(t *testing.T) {
	if rows("abc") != rows("abc") {
		t.Fatalf("rows is not deterministic")
	}
	if rows("abc") == rows("abd") {
		t.Fatalf("rows collides on similar names")
	}
}
