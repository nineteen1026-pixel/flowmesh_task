package validate

import (
	"errors"
	"testing"

	"flowmesh/internal/model"
)

// TestBug7ConditionVarsExcludesEngineInjected reproduces the first bug:
// the external enumeration of condition variables must list only the
// variables the caller is required to provide. Variables the execution
// engine injects automatically (state.<task>, run.*, output.<task>) must
// never appear in the result, because the caller cannot and should not
// supply them.
func TestBug7ConditionVarsExcludesEngineInjected(t *testing.T) {
	wf := &model.Workflow{
		Name:        "ingest",
		Version:     "1.0.0",
		MaxParallel: 2,
		Tasks: []model.Task{
			{Name: "a", Type: "extract"},
			{Name: "b", Type: "transform", Deps: []string{"a"}, When: `mode == "full" && dry-run != "true" && state.a == "succeeded" && run.id != "" && output.b != ""`},
		},
	}

	got := wf.ConditionVars()
	want := []string{"dry-run", "mode"}
	if !equalStrings(got, want) {
		t.Fatalf("ConditionVars() = %v, want %v (engine-injected state.*/run.*/output.* must be excluded)", got, want)
	}
}

// TestBug7VarsReturnsNilWhenNothingMissing reproduces the second bug:
// when every required condition variable is provided, Vars must return nil,
// not a *Error carrying zero issues.
func TestBug7VarsReturnsNilWhenNothingMissing(t *testing.T) {
	wf := &model.Workflow{
		Name:        "ingest",
		Version:     "1.0.0",
		MaxParallel: 2,
		Tasks: []model.Task{
			{Name: "a", Type: "extract"},
			{Name: "b", Type: "transform", Deps: []string{"a"}, When: `mode == "full" && dry-run != "true"`},
		},
	}

	err := Vars(wf, map[string]string{"mode": "full", "dry-run": "false"})
	if err != nil {
		var verr *Error
		if errors.As(err, &verr) {
			t.Fatalf("Vars() = *Error with %d issue(s), want nil when nothing is missing", len(verr.Issues))
		}
		t.Fatalf("Vars() = %v, want nil when nothing is missing", err)
	}

	// CollectVars must report an empty slice, not a non-nil slice, in the
	// same situation.
	if issues := CollectVars(wf, map[string]string{"mode": "full", "dry-run": "false"}); issues != nil {
		t.Fatalf("CollectVars() = %v, want nil when nothing is missing", issues)
	}
}

// TestBug7VarsStillReportsGenuinelyMissing confirms the fix does not
// swallow real problems: a caller variable that is truly missing must
// still be reported, and engine-injected variables must not be reported.
func TestBug7VarsStillReportsGenuinelyMissing(t *testing.T) {
	wf := &model.Workflow{
		Name:        "ingest",
		Version:     "1.0.0",
		MaxParallel: 2,
		Tasks: []model.Task{
			{Name: "a", Type: "extract"},
			{Name: "b", Type: "transform", Deps: []string{"a"}, When: `mode == "full" && state.a == "succeeded"`},
		},
	}

	err := Vars(wf, map[string]string{})
	if err == nil {
		t.Fatalf("Vars() = nil, want an error when mode is missing")
	}
	var verr *Error
	if !errors.As(err, &verr) {
		t.Fatalf("Vars() = %v, want *Error", err)
	}
	if len(verr.Issues) != 1 {
		t.Fatalf("len(issues) = %d, want 1 (only mode should be reported; state.a is engine-injected)", len(verr.Issues))
	}
	if verr.Issues[0].Field != "vars.mode" {
		t.Fatalf("issue field = %q, want vars.mode", verr.Issues[0].Field)
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
