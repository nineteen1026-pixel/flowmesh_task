package hook

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"flowmesh/internal/model"
)

func TestRegisterValidation(t *testing.T) {
	c := NewChain()
	if err := c.Register(Phase("nope"), "n", Func(func(context.Context, Context) error { return nil })); !errors.Is(err, ErrUnknownPhase) {
		t.Fatalf("unknown phase error = %v", err)
	}
	if err := c.Register(PhaseRunStart, "", Func(func(context.Context, Context) error { return nil })); !errors.Is(err, ErrEmptyName) {
		t.Fatalf("empty name error = %v", err)
	}
	if err := c.Register(PhaseRunStart, "n", nil); !errors.Is(err, ErrNilHook) {
		t.Fatalf("nil hook error = %v", err)
	}
	if err := c.RegisterFunc(PhaseRunStart, "n", nil); !errors.Is(err, ErrNilHook) {
		t.Fatalf("nil func error = %v", err)
	}
}

func TestFireRunsInOrder(t *testing.T) {
	c := NewChain()
	var order []string
	for _, name := range []string{"first", "second", "third"} {
		captured := name
		if err := c.RegisterFunc(PhaseTaskStart, captured, func(ctx context.Context, hc Context) error {
			order = append(order, captured)
			return nil
		}); err != nil {
			t.Fatalf("RegisterFunc error: %v", err)
		}
	}
	if err := c.Fire(context.Background(), Context{Phase: PhaseTaskStart}); err != nil {
		t.Fatalf("Fire error: %v", err)
	}
	if !reflect.DeepEqual(order, []string{"first", "second", "third"}) {
		t.Fatalf("execution order = %v", order)
	}
	if !reflect.DeepEqual(c.Names(PhaseTaskStart), []string{"first", "second", "third"}) {
		t.Fatalf("Names() = %v", c.Names(PhaseTaskStart))
	}
	if c.Len(PhaseTaskStart) != 3 || c.Total() != 3 {
		t.Fatalf("counters = %d, %d", c.Len(PhaseTaskStart), c.Total())
	}
}

func TestFireAggregatesErrors(t *testing.T) {
	c := NewChain()
	ran := 0
	_ = c.RegisterFunc(PhaseRunEnd, "bad-1", func(ctx context.Context, hc Context) error {
		ran++
		return errors.New("first failure")
	})
	_ = c.RegisterFunc(PhaseRunEnd, "ok", func(ctx context.Context, hc Context) error {
		ran++
		return nil
	})
	_ = c.RegisterFunc(PhaseRunEnd, "bad-2", func(ctx context.Context, hc Context) error {
		ran++
		return errors.New("second failure")
	})

	err := c.Fire(context.Background(), Context{Phase: PhaseRunEnd})
	if err == nil {
		t.Fatalf("Fire did not report the failures")
	}
	if ran != 3 {
		t.Fatalf("only %d hooks ran, all should run", ran)
	}
	var multi *MultiError
	if !errors.As(err, &multi) {
		t.Fatalf("error = %v, want MultiError", err)
	}
	if len(multi.Errors) != 2 || multi.Phase != PhaseRunEnd {
		t.Fatalf("MultiError = %+v", multi)
	}
	var failure *FailureError
	if !errors.As(multi.Errors[0], &failure) || failure.Name != "bad-1" {
		t.Fatalf("first failure = %v", multi.Errors[0])
	}
	if failure.Unwrap() == nil {
		t.Fatalf("FailureError did not keep its cause")
	}
}

func TestFireStopsOnCancelledContext(t *testing.T) {
	c := NewChain()
	ran := 0
	_ = c.RegisterFunc(PhaseRunStart, "one", func(ctx context.Context, hc Context) error {
		ran++
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := c.Fire(ctx, Context{Phase: PhaseRunStart})
	if err == nil {
		t.Fatalf("Fire on a cancelled context returned nil")
	}
	if ran != 0 {
		t.Fatalf("hooks ran on a cancelled context")
	}
}

func TestFireUnknownPhase(t *testing.T) {
	c := NewChain()
	if err := c.Fire(context.Background(), Context{Phase: Phase("nope")}); !errors.Is(err, ErrUnknownPhase) {
		t.Fatalf("Fire error = %v", err)
	}
}

func TestFireEmptyPhaseIsFine(t *testing.T) {
	c := NewChain()
	if err := c.Fire(context.Background(), Context{Phase: PhaseTaskEnd}); err != nil {
		t.Fatalf("Fire on an empty phase error: %v", err)
	}
}

func TestRemove(t *testing.T) {
	c := NewChain()
	_ = c.RegisterFunc(PhaseRunStart, "shared", func(ctx context.Context, hc Context) error { return nil })
	_ = c.RegisterFunc(PhaseRunEnd, "shared", func(ctx context.Context, hc Context) error { return nil })
	_ = c.RegisterFunc(PhaseRunEnd, "kept", func(ctx context.Context, hc Context) error { return nil })

	if removed := c.Remove("shared"); removed != 2 {
		t.Fatalf("Remove() = %d, want 2", removed)
	}
	if c.Total() != 1 {
		t.Fatalf("Total() = %d", c.Total())
	}
	if !reflect.DeepEqual(c.RegisteredPhases(), []Phase{PhaseRunEnd}) {
		t.Fatalf("RegisteredPhases() = %v", c.RegisteredPhases())
	}
	if c.Remove("nothing") != 0 {
		t.Fatalf("Remove of a missing name reported a removal")
	}
}

func TestContextCarriesRun(t *testing.T) {
	c := NewChain()
	run := &model.Run{ID: "run-1"}
	var seen Context
	_ = c.RegisterFunc(PhaseTaskEnd, "observe", func(ctx context.Context, hc Context) error {
		seen = hc
		return nil
	})
	if err := c.Fire(context.Background(), Context{
		Phase:    PhaseTaskEnd,
		Run:      run,
		TaskName: "a",
		Attempt:  2,
		Err:      errors.New("boom"),
	}); err != nil {
		t.Fatalf("Fire error: %v", err)
	}
	if seen.Run != run || seen.TaskName != "a" || seen.Attempt != 2 || seen.Err == nil {
		t.Fatalf("hook context = %+v", seen)
	}
}

func TestPhases(t *testing.T) {
	if len(Phases()) != 4 {
		t.Fatalf("Phases() = %v", Phases())
	}
}
