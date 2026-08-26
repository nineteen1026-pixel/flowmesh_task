// Package clock provides an injectable time source so that the rest of
// flowmesh never touches the wall clock directly. Production code uses
// System(), tests use New Fake() which advances only when told to.
package clock

import (
	"sort"
	"sync"
	"time"
)

// Clock is the minimal time surface used across flowmesh.
type Clock interface {
	// Now reports the current instant.
	Now() time.Time
	// Since reports the duration elapsed since t.
	Since(t time.Time) time.Duration
	// After returns a channel that receives once d has elapsed.
	After(d time.Duration) <-chan time.Time
	// Sleep blocks for at least d.
	Sleep(d time.Duration)
}

type systemClock struct{}

// System returns a Clock backed by the operating system time source.
func System() Clock { return systemClock{} }

func (systemClock) Now() time.Time { return time.Now() }

func (systemClock) Since(t time.Time) time.Duration { return time.Since(t) }

func (systemClock) After(d time.Duration) <-chan time.Time {
	if d <= 0 {
		ch := make(chan time.Time, 1)
		ch <- time.Now()
		return ch
	}
	return time.After(d)
}

func (systemClock) Sleep(d time.Duration) {
	if d <= 0 {
		return
	}
	time.Sleep(d)
}

// Due reports whether the instant t has been reached according to c. It
// is inclusive on the boundary: once c.Now() equals t the deadline is due,
// so a caller that re-checks after sleeping exactly to t will stop rather
// than overstep. The strict case (c.Now() past t) is obviously due too.
func Due(c Clock, t time.Time) bool {
	if c == nil {
		c = System()
	}
	return !c.Now().Before(t)
}

type waiter struct {
	deadline time.Time
	ch       chan time.Time
}

// Fake is a deterministic Clock whose current instant only moves when
// Advance or Set is called. It is safe for concurrent use.
type Fake struct {
	mu      sync.Mutex
	now     time.Time
	waiters []*waiter
}

// Epoch is the default starting instant of a Fake clock.
var Epoch = time.Date(2023, time.January, 1, 0, 0, 0, 0, time.UTC)

// NewFake returns a Fake clock positioned at Epoch.
func NewFake() *Fake { return NewFakeAt(Epoch) }

// NewFakeAt returns a Fake clock positioned at start.
func NewFakeAt(start time.Time) *Fake { return &Fake{now: start} }

// Now reports the fake current instant.
func (f *Fake) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

// Since reports the fake duration elapsed since t.
func (f *Fake) Since(t time.Time) time.Duration { return f.Now().Sub(t) }

// After registers a timer that fires once the fake clock passes d.
func (f *Fake) After(d time.Duration) <-chan time.Time {
	ch := make(chan time.Time, 1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if d <= 0 {
		ch <- f.now
		return ch
	}
	f.waiters = append(f.waiters, &waiter{deadline: f.now.Add(d), ch: ch})
	return ch
}

// Sleep advances the fake clock by d instead of blocking, which keeps
// tests deterministic and fast.
func (f *Fake) Sleep(d time.Duration) {
	if d <= 0 {
		return
	}
	f.Advance(d)
}

// Advance moves the fake clock forward by d and fires every timer whose
// deadline is reached. It reports the number of timers fired.
func (f *Fake) Advance(d time.Duration) int {
	if d < 0 {
		d = 0
	}
	f.mu.Lock()
	f.now = f.now.Add(d)
	fired := f.collectLocked()
	f.mu.Unlock()
	return f.deliver(fired)
}

// Set repositions the fake clock at t. Timers with a deadline at or
// before t fire immediately.
func (f *Fake) Set(t time.Time) int {
	f.mu.Lock()
	f.now = t
	fired := f.collectLocked()
	f.mu.Unlock()
	return f.deliver(fired)
}

// Pending reports how many timers are still waiting to fire.
func (f *Fake) Pending() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.waiters)
}

func (f *Fake) collectLocked() []*waiter {
	if len(f.waiters) == 0 {
		return nil
	}
	var fired []*waiter
	kept := f.waiters[:0]
	for _, w := range f.waiters {
		if !w.deadline.After(f.now) {
			fired = append(fired, w)
			continue
		}
		kept = append(kept, w)
	}
	f.waiters = kept
	sort.SliceStable(fired, func(i, j int) bool {
		return fired[i].deadline.Before(fired[j].deadline)
	})
	return fired
}

func (f *Fake) deliver(fired []*waiter) int {
	now := f.Now()
	for _, w := range fired {
		select {
		case w.ch <- now:
		default:
		}
	}
	return len(fired)
}
