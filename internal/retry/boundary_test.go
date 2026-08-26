package retry

import (
	"testing"
	"time"

	"flowmesh/internal/clock"
)

// TestWaitForBoundaryEqual exercises the case the fix targets: the delay
// exactly equals the remaining time. The wait must execute, the clock must
// land on the deadline, and a follow-up call must refuse to overstep.
func TestWaitForBoundaryEqual(t *testing.T) {
	fake := clock.NewFake()
	deadline := fake.Now().Add(10 * time.Millisecond)
	s := NewSleeper(Policy{MaxAttempts: 3, BaseDelay: 10 * time.Millisecond, Multiplier: 2}, fake)

	waited, ok := s.WaitFor(1, 0, deadline)
	if !ok {
		t.Fatalf("WaitFor rejected a delay that exactly fits the remaining time")
	}
	if waited != 10*time.Millisecond {
		t.Fatalf("WaitFor waited %s, want 10ms", waited)
	}
	if got := fake.Now(); !got.Equal(deadline) {
		t.Fatalf("clock at %s, want to land on the deadline %s", got, deadline)
	}
	if _, ok := s.WaitFor(2, 0, deadline); ok {
		t.Fatalf("WaitFor retried after the clock reached the deadline")
	}
}

// TestWaitForFitsUnderBoundary covers a delay that is strictly smaller than
// the remaining time: the wait runs and the clock stays short of the deadline.
func TestWaitForFitsUnderBoundary(t *testing.T) {
	fake := clock.NewFake()
	deadline := fake.Now().Add(10 * time.Millisecond)
	s := NewSleeper(Policy{MaxAttempts: 3, BaseDelay: 4 * time.Millisecond, Multiplier: 2}, fake)

	waited, ok := s.WaitFor(1, 0, deadline)
	if !ok {
		t.Fatalf("WaitFor rejected a delay that fits under the remaining time")
	}
	if waited != 4*time.Millisecond {
		t.Fatalf("WaitFor waited %s, want 4ms", waited)
	}
	if got := fake.Now(); !got.Before(deadline) {
		t.Fatalf("clock at %s, must stay before the deadline %s", got, deadline)
	}
	remaining := deadline.Sub(fake.Now())
	if remaining != 6*time.Millisecond {
		t.Fatalf("remaining = %s, want 6ms", remaining)
	}
}

// TestWaitForExceedsBoundary covers a delay that is larger than the remaining
// time: the wait must be refused so the deadline is never crossed.
func TestWaitForExceedsBoundary(t *testing.T) {
	fake := clock.NewFake()
	deadline := fake.Now().Add(5 * time.Millisecond)
	s := NewSleeper(Policy{MaxAttempts: 3, BaseDelay: 20 * time.Millisecond, Multiplier: 2}, fake)

	waited, ok := s.WaitFor(1, 0, deadline)
	if ok {
		t.Fatalf("WaitFor accepted a delay that exceeds the remaining time")
	}
	if waited != 0 {
		t.Fatalf("WaitFor reported %s slept, want 0", waited)
	}
	if got := fake.Now(); !got.Equal(clock.Epoch) {
		t.Fatalf("clock moved to %s, must not advance when the wait is refused", got)
	}
}

// TestWaitForPastDeadline covers a call made once the deadline has already
// been crossed: refused without sleeping, regardless of the computed delay.
func TestWaitForPastDeadline(t *testing.T) {
	fake := clock.NewFake()
	deadline := fake.Now().Add(10 * time.Millisecond)
	fake.Advance(15 * time.Millisecond)
	s := NewSleeper(Policy{MaxAttempts: 3, BaseDelay: 10 * time.Millisecond, Multiplier: 2}, fake)

	waited, ok := s.WaitFor(1, 0, deadline)
	if ok {
		t.Fatalf("WaitFor accepted a call made past the deadline")
	}
	if waited != 0 {
		t.Fatalf("WaitFor reported %s slept, want 0", waited)
	}
}

// TestWaitForZeroDelayAtDeadline covers the degenerate zero-delay policy at
// the boundary: no sleep, but the caller still gets a go-ahead because the
// delay (zero) fits the remaining time.
func TestWaitForZeroDelayAtDeadline(t *testing.T) {
	fake := clock.NewFake()
	deadline := fake.Now().Add(10 * time.Millisecond)
	s := NewSleeper(Policy{MaxAttempts: 3, BaseDelay: 0, Multiplier: 2}, fake)

	waited, ok := s.WaitFor(1, 0, deadline)
	if !ok {
		t.Fatalf("WaitFor rejected a zero delay that fits the remaining time")
	}
	if waited != 0 {
		t.Fatalf("WaitFor reported %s, want 0", waited)
	}
	if got := fake.Now(); !got.Equal(clock.Epoch) {
		t.Fatalf("clock moved to %s, must not advance for a zero delay", got)
	}
}
