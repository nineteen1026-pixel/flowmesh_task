package validate

import (
	"errors"
	"reflect"
	"testing"

	"flowmesh/internal/model"
)

func verifyWorkflow() *model.Workflow {
	return &model.Workflow{
		Name:        "ingest",
		Version:     "1.0.0",
		MaxParallel: 2,
		Tasks: []model.Task{
			{Name: "a", Type: "extract"},
			{Name: "b", Type: "load", Deps: []string{"a"}, When: `mode == "full"`},
			{Name: "c", Type: "load", Deps: []string{"a"}, When: `state.a == "succeeded" && dry-run != "true"`},
		},
	}
}

// TestVerifyVarsAcceptsACompleteRun checks the run variable pre-flight: it
// must accept a run that defines every variable a condition reads and must
// still report the ones a run leaves out.
func TestVerifyVarsAcceptsACompleteRun(t *testing.T) {
	wf := verifyWorkflow()

	want := []string{"dry-run", "mode"}
	if got := wf.ConditionVars(); !reflect.DeepEqual(got, want) {
		t.Fatalf("ConditionVars() = %v, want %v", got, want)
	}

	complete := map[string]string{"mode": "full", "dry-run": "false"}
	if err := Vars(wf, complete); err != nil {
		t.Fatalf("Vars() with every condition variable defined error = %v", err)
	}

	err := Vars(wf, map[string]string{"mode": "full"})
	if err == nil {
		t.Fatalf("Vars() accepted a run that does not define dry-run")
	}
	var verr *Error
	if !errors.As(err, &verr) || len(verr.Issues) != 1 {
		t.Fatalf("Vars() error = %v, want one issue in a *validate.Error", err)
	}

	if err := Vars(&model.Workflow{Name: "plain", Version: "1", MaxParallel: 1,
		Tasks: []model.Task{{Name: "a", Type: "extract"}}}, nil); err != nil {
		t.Fatalf("Vars() on a workflow without conditions error = %v", err)
	}
}
