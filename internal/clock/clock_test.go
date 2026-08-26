package clock

import (
	"testing"
	"time"
)

func TestSystemClockMovesForward(t *testing.T) {
	c := System()
	first := c.Now()
	if c.Since(first) < 0 {
		t.Fatalf("Since returned a negative duration")
	}
	c.Sleep(0)
	select {
	case <-c.After(0):
	case <-time.After(time.Second):
		t.Fatalf("After(0) did not fire immediately")
	}
}

func TestFakeAdvance(t *testing.T) {
	f := NewFake()
	start := f.Now()
	if !start.Equal(Epoch) {
		t.Fatalf("NewFake() = %s, want %s", start, Epoch)
	}
	f.Advance(90 * time.Second)
	if got := f.Since(start); got != 90*time.Second {
		t.Fatalf("Since() = %s, want 90s", got)
	}
}

func TestFakeTimerFires(t *testing.T) {
	f := NewFake()
	ch := f.After(5 * time.Second)
	select {
	case <-ch:
		t.Fatalf("timer fired before the clock advanced")
	default:
	}
	if f.Pending() != 1 {
		t.Fatalf("Pending() = %d, want 1", f.Pending())
	}
	if fired := f.Advance(5 * time.Second); fired != 1 {
		t.Fatalf("Advance fired %d timers, want 1", fired)
	}
	select {
	case at := <-ch:
		if !at.Equal(f.Now()) {
			t.Fatalf("timer delivered %s, want %s", at, f.Now())
		}
	default:
		t.Fatalf("timer did not fire after advancing")
	}
	if f.Pending() != 0 {
		t.Fatalf("Pending() = %d, want 0", f.Pending())
	}
}

func TestFakeAfterZeroFiresImmediately(t *testing.T) {
	f := NewFake()
	select {
	case <-f.After(0):
	default:
		t.Fatalf("After(0) did not fire immediately")
	}
}

func TestFakeSleepAdvances(t *testing.T) {
	f := NewFake()
	f.Sleep(2 * time.Second)
	if got := f.Now().Sub(Epoch); got != 2*time.Second {
		t.Fatalf("after Sleep the clock moved %s, want 2s", got)
	}
	f.Sleep(-time.Second)
	if got := f.Now().Sub(Epoch); got != 2*time.Second {
		t.Fatalf("negative Sleep moved the clock to %s", got)
	}
}

func TestFakeSetFiresDueTimers(t *testing.T) {
	f := NewFakeAt(Epoch)
	early := f.After(time.Second)
	late := f.After(time.Hour)
	if fired := f.Set(Epoch.Add(10 * time.Second)); fired != 1 {
		t.Fatalf("Set fired %d timers, want 1", fired)
	}
	select {
	case <-early:
	default:
		t.Fatalf("early timer did not fire")
	}
	select {
	case <-late:
		t.Fatalf("late timer fired too early")
	default:
	}
}

func TestFakeImplementsClock(t *testing.T) {
	var c Clock = NewFake()
	if c.Now().IsZero() {
		t.Fatalf("fake clock reported the zero time")
	}
}

func TestDueIsInclusiveOnTheBoundary(t *testing.T) {
	f := NewFake()
	deadline := f.Now().Add(10 * time.Second)

	if Due(f, deadline) {
		t.Fatalf("Due reported true before the deadline")
	}

	// Landing exactly on the deadline must count as due, so a retry loop
	// that just slept to the boundary stops instead of overstepping.
	f.Set(deadline)
	if !Due(f, deadline) {
		t.Fatalf("Due reported false when the clock equals the deadline")
	}

	// Strictly past the deadline is obviously due.
	f.Advance(time.Nanosecond)
	if !Due(f, deadline) {
		t.Fatalf("Due reported false past the deadline")
	}

	// Nil clock falls back to the system clock and must not panic.
	if !Due(nil, time.Now().Add(-time.Second)) {
		t.Fatalf("Due(nil, past) reported false")
	}
}
