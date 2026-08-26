package registry_test

import (
	"context"
	"errors"
	"testing"

	"flowmesh/internal/clock"
	"flowmesh/internal/model"
	"flowmesh/internal/registry"
	"flowmesh/internal/sample"
)

func verifyHandler() registry.Handler {
	return registry.HandlerFunc(func(ctx context.Context, task model.Task, attempt int) (registry.Result, error) {
		return registry.Result{Note: "ok"}, nil
	})
}

// TestVerifyHandlerTableInstallsEveryType checks that a handler table with an
// unusable entry is reported instead of silently accepted, and that the
// built-in workflow really gets its own handler for every task type.
func TestVerifyHandlerTableInstallsEveryType(t *testing.T) {
	r := registry.New()
	err := r.RegisterTable(registry.Table{"good": verifyHandler(), "broken": nil})
	if !errors.Is(err, registry.ErrNilHandler) {
		t.Fatalf("RegisterTable with an unusable entry error = %v, want ErrNilHandler (types now %v)",
			err, r.Types())
	}

	reg := sample.Registry(clock.NewFake())
	for _, kind := range sample.Workflow().Types() {
		if !reg.Has(kind) {
			t.Fatalf("no handler registered for task type %q, registry holds %v", kind, reg.Types())
		}
	}

	handler, err := reg.Lookup("notify")
	if err != nil {
		t.Fatalf("Lookup(notify) error: %v", err)
	}
	result, err := handler.Execute(context.Background(), model.Task{Name: "notify", Type: "notify"}, 1)
	if err != nil {
		t.Fatalf("Execute error: %v", err)
	}
	if result.Output != "1 message" {
		t.Fatalf("notify handler result = %+v, want the notify output", result)
	}
}
