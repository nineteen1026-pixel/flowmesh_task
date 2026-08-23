package retry

import (
	"errors"
	"testing"
	"time"

	"flowmesh/internal/clock"
)

func TestDefaultIsValid(t *testing.T) {
	if err := Default().Validate(); err != nil {
		t.Fatalf("Default().Validate() error: %v", err)
	}
}

func TestNormalizeClamps(t *testing.T) {
	p := Policy{
		MaxAttempts:    0,
		BaseDelay:      -time.Second,
		MaxDelay:       -time.Second,
		Multiplier:     0.5,
		JitterFraction: 3,
	}.Normalize()
	if p.MaxAttempts != 1 {
		t.Errorf("MaxAttempts = %d", p.MaxAttempts)
	}
	if p.BaseDelay != 0 || p.MaxDelay != 0 {
		t.Errorf("delays = %s, %s", p.BaseDelay, p.MaxDelay)
	}
	if p.Multiplier != 1 {
		t.Errorf("Multiplier = %v", p.Multiplier)
	}
	if p.JitterFraction != 1 {
		t.Errorf("JitterFraction = %v", p.JitterFraction)
	}
}

func TestNormalizeCapsBaseDelay(t *testing.T) {
	p := Policy{MaxAttempts: 2, BaseDelay: time.Minute, MaxDelay: time.Second, Multiplier: 2}.Normalize()
	if p.BaseDelay != time.Second {
		t.Fatalf("BaseDelay = %s, want 1s", p.BaseDelay)
	}
}

func TestValidateRejectsBadFields(t *testing.T) {
	bad := []Policy{
		{MaxAttempts: 0, Multiplier: 2},
		{MaxAttempts: 1, BaseDelay: -1, Multiplier: 2},
		{MaxAttempts: 1, MaxDelay: -1, Multiplier: 2},
		{MaxAttempts: 1, Multiplier: 0.5},
		{MaxAttempts: 1, Multiplier: 2, JitterFraction: 1.5},
	}
	for i, p := range bad {
		if err := p.Validate(); err == nil {
			t.Errorf("case %d: Validate() accepted %+v", i, p)
		}
	}
}

func TestBackoffGrowsAndCaps(t *testing.T) {
	p := Policy{MaxAttempts: 6, BaseDelay: 10 * time.Millisecond, MaxDelay: 80 * time.Millisecond, Multiplier: 2}
	want := []time.Duration{
		10 * time.Millisecond,
		20 * time.Millisecond,
		40 * time.Millisecond,
		80 * time.Millisecond,
		80 * time.Millisecond,
	}
	for i, expected := range want {
		if got := p.Backoff(i + 1); got != expected {
			t.Errorf("Backoff(%d) = %s, want %s", i+1, got, expected)
		}
	}
	if got := p.Backoff(0); got != 10*time.Millisecond {
		t.Errorf("Backoff(0) = %s, want the base delay", got)
	}
}

func TestBackoffWithoutCap(t *testing.T) {
	p := Policy{MaxAttempts: 4, BaseDelay: time.Millisecond, Multiplier: 3}
	if got := p.Backoff(3); got != 9*time.Millisecond {
		t.Fatalf("Backoff(3) = %s, want 9ms", got)
	}
}

func TestShouldRetry(t *testing.T) {
	p := Policy{MaxAttempts: 3, BaseDelay: time.Millisecond, Multiplier: 2}
	boom := errors.New("boom")
	if p.ShouldRetry(1, nil) {
		t.Errorf("ShouldRetry with a nil error = true")
	}
	if !p.ShouldRetry(1, boom) || !p.ShouldRetry(2, boom) {
		t.Errorf("ShouldRetry should allow attempts 1 and 2")
	}
	if p.ShouldRetry(3, boom) {
		t.Errorf("ShouldRetry allowed more than MaxAttempts")
	}
	if p.ShouldRetry(0, boom) {
		t.Errorf("ShouldRetry accepted attempt 0")
	}
	if p.ShouldRetry(1, Permanent(boom)) {
		t.Errorf("ShouldRetry retried a permanent error")
	}
}

func TestRetryableAndPermanent(t *testing.T) {
	if Retryable(nil) {
		t.Errorf("Retryable(nil) = true")
	}
	boom := errors.New("boom")
	if !Retryable(boom) {
		t.Errorf("Retryable(boom) = false")
	}
	wrapped := Permanent(boom)
	if !errors.Is(wrapped, ErrPermanent) {
		t.Errorf("Permanent did not wrap ErrPermanent")
	}
	if Retryable(wrapped) {
		t.Errorf("Retryable(permanent) = true")
	}
	if Permanent(nil) != nil {
		t.Errorf("Permanent(nil) should stay nil")
	}
}

func TestJitterIsBoundedAndDeterministic(t *testing.T) {
	p := Policy{MaxAttempts: 3, BaseDelay: 100 * time.Millisecond, MaxDelay: time.Second, Multiplier: 2, JitterFraction: 0.5}
	base := p.Backoff(1)
	limit := p.JitterCap(1)
	if limit != 50*time.Millisecond {
		t.Fatalf("JitterCap(1) = %s, want 50ms", limit)
	}
	for seed := uint64(0); seed < 200; seed++ {
		got := p.DelayFor(1, seed)
		if got < base || got > base+limit {
			t.Fatalf("DelayFor(1, %d) = %s, outside [%s, %s]", seed, got, base, base+limit)
		}
		if got != p.DelayFor(1, seed) {
			t.Fatalf("DelayFor is not deterministic for seed %d", seed)
		}
	}
}

func TestDelayForWithoutJitter(t *testing.T) {
	p := Policy{MaxAttempts: 2, BaseDelay: 10 * time.Millisecond, Multiplier: 2}
	if got := p.DelayFor(1, 42); got != 10*time.Millisecond {
		t.Fatalf("DelayFor without jitter = %s", got)
	}
}

func TestDelayForNeverExceedsMaxDelay(t *testing.T) {
	p := Policy{MaxAttempts: 5, BaseDelay: 90 * time.Millisecond, MaxDelay: 100 * time.Millisecond, Multiplier: 2, JitterFraction: 1}
	for seed := uint64(0); seed < 100; seed++ {
		if got := p.DelayFor(1, seed); got > 100*time.Millisecond {
			t.Fatalf("DelayFor exceeded MaxDelay: %s", got)
		}
	}
}

func TestWithMaxAttempts(t *testing.T) {
	p := Default()
	if got := p.WithMaxAttempts(7); got.MaxAttempts != 7 {
		t.Fatalf("WithMaxAttempts(7) = %d", got.MaxAttempts)
	}
	if got := p.WithMaxAttempts(0); got.MaxAttempts != p.MaxAttempts {
		t.Fatalf("WithMaxAttempts(0) changed the budget to %d", got.MaxAttempts)
	}
}

func TestTotalBudget(t *testing.T) {
	p := Policy{MaxAttempts: 3, BaseDelay: 10 * time.Millisecond, Multiplier: 2}
	if got := p.TotalBudget(); got != 30*time.Millisecond {
		t.Fatalf("TotalBudget() = %s, want 30ms", got)
	}
	single := Policy{MaxAttempts: 1, BaseDelay: time.Second, Multiplier: 2}
	if got := single.TotalBudget(); got != 0 {
		t.Fatalf("TotalBudget() with one attempt = %s", got)
	}
}

func TestSleeperUsesInjectedClock(t *testing.T) {
	fake := clock.NewFake()
	s := NewSleeper(Policy{MaxAttempts: 3, BaseDelay: 20 * time.Millisecond, Multiplier: 2}, fake)
	waited := s.Wait(2, 1)
	if waited != 40*time.Millisecond {
		t.Fatalf("Wait returned %s, want 40ms", waited)
	}
	if got := fake.Now().Sub(clock.Epoch); got != 40*time.Millisecond {
		t.Fatalf("clock advanced %s, want 40ms", got)
	}
	if NewSleeper(Default(), nil).Clock == nil {
		t.Fatalf("NewSleeper(nil) did not install a default clock")
	}
}
