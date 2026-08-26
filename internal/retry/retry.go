// Package retry holds the backoff policy applied to failing tasks:
// attempt budget, exponential delay growth, a jitter bound and the
// classification of retryable errors.
package retry

import (
	"errors"
	"fmt"
	"time"

	"flowmesh/internal/clock"
)

// ErrPermanent marks an error that must not be retried. Wrap a cause
// with Permanent to opt out of the retry loop.
var ErrPermanent = errors.New("retry: permanent error")

// Policy describes how a failing operation is retried.
type Policy struct {
	// MaxAttempts is the total number of attempts including the first
	// one. Values below one are normalised to one.
	MaxAttempts int
	// BaseDelay is the delay after the first failure.
	BaseDelay time.Duration
	// MaxDelay caps the delay after exponential growth.
	MaxDelay time.Duration
	// Multiplier is the exponential growth factor. Values below one are
	// normalised to one, which yields a constant delay.
	Multiplier float64
	// JitterFraction is the fraction of the computed delay that jitter
	// may add, in the range [0, 1].
	JitterFraction float64
}

// Default returns a conservative policy suitable for short tasks.
func Default() Policy {
	return Policy{
		MaxAttempts:    3,
		BaseDelay:      50 * time.Millisecond,
		MaxDelay:       2 * time.Second,
		Multiplier:     2,
		JitterFraction: 0.2,
	}
}

// Normalize returns a copy of the policy with every field clamped into
// its valid range.
func (p Policy) Normalize() Policy {
	out := p
	if out.MaxAttempts < 1 {
		out.MaxAttempts = 1
	}
	if out.BaseDelay < 0 {
		out.BaseDelay = 0
	}
	if out.Multiplier < 1 {
		out.Multiplier = 1
	}
	if out.MaxDelay < 0 {
		out.MaxDelay = 0
	}
	if out.MaxDelay > 0 && out.BaseDelay > out.MaxDelay {
		out.BaseDelay = out.MaxDelay
	}
	if out.JitterFraction < 0 {
		out.JitterFraction = 0
	}
	if out.JitterFraction > 1 {
		out.JitterFraction = 1
	}
	return out
}

// Validate reports whether the policy fields are inside their allowed
// ranges without normalising them.
func (p Policy) Validate() error {
	if p.MaxAttempts < 1 {
		return fmt.Errorf("retry: max attempts must be >= 1, got %d", p.MaxAttempts)
	}
	if p.BaseDelay < 0 {
		return fmt.Errorf("retry: base delay must be >= 0, got %s", p.BaseDelay)
	}
	if p.MaxDelay < 0 {
		return fmt.Errorf("retry: max delay must be >= 0, got %s", p.MaxDelay)
	}
	if p.Multiplier < 1 {
		return fmt.Errorf("retry: multiplier must be >= 1, got %v", p.Multiplier)
	}
	if p.JitterFraction < 0 || p.JitterFraction > 1 {
		return fmt.Errorf("retry: jitter fraction must be within [0,1], got %v", p.JitterFraction)
	}
	return nil
}

// WithMaxAttempts returns a copy of the policy with a different attempt
// budget. A budget below one keeps the original value.
func (p Policy) WithMaxAttempts(n int) Policy {
	if n < 1 {
		return p
	}
	out := p
	out.MaxAttempts = n
	return out
}

// ShouldRetry reports whether another attempt is allowed after the
// given attempt number failed with err. Attempts are one based.
func (p Policy) ShouldRetry(attempt int, err error) bool {
	if err == nil {
		return false
	}
	if !Retryable(err) {
		return false
	}
	norm := p.Normalize()
	return attempt >= 1 && attempt < norm.MaxAttempts
}

// Backoff returns the base delay before the given attempt is retried,
// without jitter. Attempts are one based, so Backoff(1) is the pause
// between the first and the second attempt.
func (p Policy) Backoff(attempt int) time.Duration {
	norm := p.Normalize()
	if attempt < 1 {
		attempt = 1
	}
	delay := float64(norm.BaseDelay)
	for i := 1; i < attempt; i++ {
		delay *= norm.Multiplier
		if norm.MaxDelay > 0 && delay >= float64(norm.MaxDelay) {
			return norm.MaxDelay
		}
	}
	if norm.MaxDelay > 0 && delay > float64(norm.MaxDelay) {
		return norm.MaxDelay
	}
	return time.Duration(delay)
}

// JitterCap returns the largest jitter that may be added on top of the
// backoff of the given attempt.
func (p Policy) JitterCap(attempt int) time.Duration {
	norm := p.Normalize()
	base := p.Backoff(attempt)
	return time.Duration(float64(base) * norm.JitterFraction)
}

// DelayFor returns the concrete delay for an attempt, mixing in a
// deterministic jitter derived from seed. The result never exceeds
// MaxDelay when one is configured.
func (p Policy) DelayFor(attempt int, seed uint64) time.Duration {
	norm := p.Normalize()
	base := p.Backoff(attempt)
	spread := p.JitterCap(attempt)
	if spread <= 0 {
		return base
	}
	jitter := time.Duration(mix(seed) % uint64(spread+1))
	total := base + jitter
	if norm.MaxDelay > 0 && total > norm.MaxDelay {
		return norm.MaxDelay
	}
	return total
}

// TotalBudget sums the backoff delays of every retry the policy allows,
// which bounds how long a task may spend waiting.
func (p Policy) TotalBudget() time.Duration {
	norm := p.Normalize()
	var total time.Duration
	for attempt := 1; attempt < norm.MaxAttempts; attempt++ {
		total += p.Backoff(attempt) + p.JitterCap(attempt)
	}
	return total
}

// Permanent wraps err so that Retryable reports false for it.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %v", ErrPermanent, err)
}

// Retryable reports whether err is eligible for another attempt.
func Retryable(err error) bool {
	if err == nil {
		return false
	}
	return !errors.Is(err, ErrPermanent)
}

// Sleeper pauses between attempts using an injected clock.
type Sleeper struct {
	Policy Policy
	Clock  clock.Clock
}

// NewSleeper builds a Sleeper, defaulting to the system clock.
func NewSleeper(p Policy, c clock.Clock) *Sleeper {
	if c == nil {
		c = clock.System()
	}
	return &Sleeper{Policy: p, Clock: c}
}

// Wait pauses for the delay computed for the given attempt and reports
// the duration it waited.
func (s *Sleeper) Wait(attempt int, seed uint64) time.Duration {
	delay := s.Policy.DelayFor(attempt, seed)
	if delay > 0 {
		s.Clock.Sleep(delay)
	}
	return delay
}

// WaitFor pauses before the given attempt is retried without ever sleeping
// past deadline. It reports false when the delay would not fit in the time
// the deadline leaves, in which case the caller must stop retrying. The
// fit is inclusive on the boundary: a delay that exactly equals the
// remaining time is allowed, lands the clock on the deadline, and leaves
// the subsequent Due check true so no retry can overstep.
func (s *Sleeper) WaitFor(attempt int, seed uint64, deadline time.Time) (time.Duration, bool) {
	if clock.Due(s.Clock, deadline) {
		return 0, false
	}
	delay := s.Policy.DelayFor(attempt, seed)
	if remaining := deadline.Sub(s.Clock.Now()); delay > remaining {
		return 0, false
	}
	if delay > 0 {
		s.Clock.Sleep(delay)
	}
	return delay, true
}

// mix scrambles a seed so that consecutive seeds produce spread out
// jitter values.
func mix(seed uint64) uint64 {
	seed ^= seed >> 33
	seed *= 0xff51afd7ed558ccd
	seed ^= seed >> 33
	seed *= 0xc4ceb9fe1a85ec53
	seed ^= seed >> 33
	return seed
}
