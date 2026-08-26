package retry

import (
	"testing"
	"time"

	"flowmesh/internal/clock"
)

// TestVerifyWaitForUsesTheWholeDeadline checks the deadline boundary of the
// bounded wait: a delay that exactly fits the remaining time is still taken,
// and a deadline that has just arrived stops the retry loop.
func TestVerifyWaitForUsesTheWholeDeadline(t *testing.T) {
	fake := clock.NewFake()
	sleeper := NewSleeper(Policy{MaxAttempts: 3, BaseDelay: 10 * time.Millisecond, Multiplier: 2}, fake)
	start := fake.Now()
	deadline := start.Add(10 * time.Millisecond)

	waited, ok := sleeper.WaitFor(1, 0, deadline)
	if !ok {
		t.Fatalf("WaitFor gave up although the delay of %s exactly fits the %s left until the deadline",
			sleeper.Policy.DelayFor(1, 0), deadline.Sub(start))
	}
	if waited != 10*time.Millisecond {
		t.Fatalf("WaitFor waited %s, want 10ms", waited)
	}
	if got := fake.Now(); !got.Equal(deadline) {
		t.Fatalf("clock is at %s after the wait, want %s", got, deadline)
	}

	if waited, ok := sleeper.WaitFor(2, 0, deadline); ok {
		t.Fatalf("WaitFor waited %s past the deadline", waited)
	}

	idle := NewSleeper(Policy{MaxAttempts: 3, Multiplier: 1}, clock.NewFake())
	if waited, ok := idle.WaitFor(1, 0, idle.Clock.Now()); ok {
		t.Fatalf("WaitFor reported another attempt (waited %s) although the deadline has arrived", waited)
	}
}
