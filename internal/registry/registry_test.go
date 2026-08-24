package registry

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"flowmesh/internal/model"
)

func noop(ctx context.Context, task model.Task, attempt int) (Result, error) {
	return Result{Note: "ok"}, nil
}

func TestRegisterAndLookup(t *testing.T) {
	r := New()
	if err := r.RegisterFunc("extract", noop); err != nil {
		t.Fatalf("RegisterFunc error: %v", err)
	}
	handler, err := r.Lookup("extract")
	if err != nil {
		t.Fatalf("Lookup error: %v", err)
	}
	result, err := handler.Execute(context.Background(), model.Task{Name: "a"}, 1)
	if err != nil || result.Note != "ok" {
		t.Fatalf("Execute = %+v, %v", result, err)
	}
	if !r.Has("extract") || r.Len() != 1 {
		t.Fatalf("registry state is wrong")
	}
}

func TestRegisterTableRejectsNilHandler(t *testing.T) {
	r := New()
	h := HandlerFunc(noop)
	// Sorted order places "bad" before "good", so the nil entry is hit
	// before any handler is installed.
	table := Table{"bad": nil, "good": h}
	err := r.RegisterTable(table)
	if !errors.Is(err, ErrNilHandler) {
		t.Fatalf("RegisterTable with a nil entry error = %v, want ErrNilHandler", err)
	}
	// The good entry must not have leaked in before the failure stopped the
	// installation.
	if r.Has("good") {
		t.Fatalf("RegisterTable partially installed handlers despite the nil entry error")
	}
	// The offending type name should appear in the message so the caller
	// can find the broken entry.
	if !strings.Contains(err.Error(), "bad") {
		t.Fatalf("RegisterTable error = %q, want it to name the nil entry", err.Error())
	}
}

func TestRegisterValidation(t *testing.T) {
	r := New()
	if err := r.Register("", HandlerFunc(noop)); !errors.Is(err, ErrEmptyType) {
		t.Fatalf("Register(\"\") error = %v", err)
	}
	if err := r.Register("x", nil); !errors.Is(err, ErrNilHandler) {
		t.Fatalf("Register(nil) error = %v", err)
	}
	if err := r.RegisterFunc("x", nil); !errors.Is(err, ErrNilHandler) {
		t.Fatalf("RegisterFunc(nil) error = %v", err)
	}
	if err := r.Register("x", HandlerFunc(noop)); err != nil {
		t.Fatalf("Register error: %v", err)
	}
	var dup *DuplicateError
	if err := r.Register("x", HandlerFunc(noop)); !errors.As(err, &dup) {
		t.Fatalf("duplicate Register error = %v", err)
	}
}

func TestReplace(t *testing.T) {
	r := New()
	if err := r.Register("x", HandlerFunc(noop)); err != nil {
		t.Fatalf("Register error: %v", err)
	}
	replacement := HandlerFunc(func(ctx context.Context, task model.Task, attempt int) (Result, error) {
		return Result{Note: "replaced"}, nil
	})
	if err := r.Replace("x", replacement); err != nil {
		t.Fatalf("Replace error: %v", err)
	}
	handler, _ := r.Lookup("x")
	result, _ := handler.Execute(context.Background(), model.Task{}, 1)
	if result.Note != "replaced" {
		t.Fatalf("Replace did not take effect: %+v", result)
	}
	if err := r.Replace("", replacement); !errors.Is(err, ErrEmptyType) {
		t.Fatalf("Replace(\"\") error = %v", err)
	}
	if err := r.Replace("x", nil); !errors.Is(err, ErrNilHandler) {
		t.Fatalf("Replace(nil) error = %v", err)
	}
}

func TestLookupFallsBackToDefault(t *testing.T) {
	r := New()
	var notFound *NotFoundError
	if _, err := r.Lookup("missing"); !errors.As(err, &notFound) {
		t.Fatalf("Lookup error = %v, want NotFoundError", err)
	}
	if r.HasDefault() {
		t.Fatalf("HasDefault() = true on a fresh registry")
	}
	r.SetDefault(HandlerFunc(noop))
	if !r.HasDefault() {
		t.Fatalf("HasDefault() = false after SetDefault")
	}
	if _, err := r.Lookup("missing"); err != nil {
		t.Fatalf("Lookup with a default error: %v", err)
	}
	r.SetDefault(nil)
	if _, err := r.Lookup("missing"); err == nil {
		t.Fatalf("clearing the default did not restore the error")
	}
}

func TestTypesAndUnregister(t *testing.T) {
	r := New()
	_ = r.RegisterFunc("b", noop)
	_ = r.RegisterFunc("a", noop)
	if !reflect.DeepEqual(r.Types(), []string{"a", "b"}) {
		t.Fatalf("Types() = %v", r.Types())
	}
	if !r.Unregister("a") {
		t.Fatalf("Unregister(a) = false")
	}
	if r.Unregister("a") {
		t.Fatalf("Unregister(a) twice = true")
	}
	if r.Len() != 1 {
		t.Fatalf("Len() = %d", r.Len())
	}
}

func TestMissing(t *testing.T) {
	wf := &model.Workflow{
		Name: "wf",
		Tasks: []model.Task{
			{Name: "a", Type: "extract"},
			{Name: "b", Type: "load"},
			{Name: "c", Type: "load"},
		},
	}
	r := New()
	_ = r.RegisterFunc("extract", noop)
	if got := r.Missing(wf); !reflect.DeepEqual(got, []string{"load"}) {
		t.Fatalf("Missing() = %v", got)
	}
	if got := r.Missing(nil); got != nil {
		t.Fatalf("Missing(nil) = %v", got)
	}
	r.SetDefault(HandlerFunc(noop))
	if got := r.Missing(wf); got != nil {
		t.Fatalf("Missing() with a default = %v", got)
	}
}
