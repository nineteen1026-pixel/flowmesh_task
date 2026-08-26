package hook

import (
	"context"
	"errors"
	"testing"

	"flowmesh/internal/state"
)

// TestVerifyHookFailuresStayInspectable checks that a failure reported by a
// hook can still be classified by the caller: both the sentinel and the
// concrete error of the underlying cause must be reachable.
func TestVerifyHookFailuresStayInspectable(t *testing.T) {
	_, direct := state.Advance(state.Succeeded, state.Running)
	if direct == nil {
		t.Fatalf("Advance(succeeded, running) returned no error")
	}
	if !errors.Is(direct, state.ErrIllegalTransition) {
		t.Fatalf("errors.Is(%v, state.ErrIllegalTransition) = false", direct)
	}

	c := NewChain()
	if err := c.RegisterFunc(PhaseTaskEnd, "advance", func(ctx context.Context, hc Context) error {
		_, err := state.Advance(state.Succeeded, state.Running)
		return err
	}); err != nil {
		t.Fatalf("RegisterFunc error: %v", err)
	}

	fired := c.Fire(context.Background(), Context{Phase: PhaseTaskEnd})
	if fired == nil {
		t.Fatalf("Fire did not report the hook failure")
	}
	var transition *state.TransitionError
	if !errors.As(fired, &transition) {
		t.Fatalf("errors.As(%v, **state.TransitionError) = false", fired)
	}
	if transition.From != state.Succeeded || transition.To != state.Running {
		t.Fatalf("transition error = %+v", transition)
	}
	if !errors.Is(fired, state.ErrIllegalTransition) {
		t.Fatalf("errors.Is(%v, state.ErrIllegalTransition) = false", fired)
	}
}
