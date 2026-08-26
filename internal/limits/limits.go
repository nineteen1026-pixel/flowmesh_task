// Package limits implements the concurrency guard used by the
// scheduler: a global token budget plus optional per task type budgets.
package limits

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
)

// ErrBadCapacity is returned when a limiter is built with a non
// positive global capacity.
var ErrBadCapacity = errors.New("limits: capacity must be > 0")

// ErrNotHeld is returned when a token is released that was never
// acquired.
var ErrNotHeld = errors.New("limits: no token held for that key")

// BusyError reports that no token was available for a key.
type BusyError struct {
	Key      string
	Capacity int
}

func (e *BusyError) Error() string {
	return fmt.Sprintf("limits: no capacity for %q (limit %d)", e.Key, e.Capacity)
}

// Limiter tracks a global budget and per key budgets. It is safe for
// concurrent use. TryAcquire never blocks: it either hands out a token
// or reports that the budget is exhausted (counting it as rejected).
// Acquire blocks on a condition variable until a token frees up or the
// context is cancelled, and never reports a rejection for a token that
// was merely queued behind other waiters.
type Limiter struct {
	mu       sync.Mutex
	global   int
	inUse    int
	perKey   map[string]int
	keyInUse map[string]int
	acquired uint64
	rejected uint64
	cond     *sync.Cond
}

// New builds a limiter with the given global capacity.
func New(global int) (*Limiter, error) {
	if global <= 0 {
		return nil, ErrBadCapacity
	}
	l := &Limiter{
		global:   global,
		perKey:   make(map[string]int),
		keyInUse: make(map[string]int),
	}
	l.cond = sync.NewCond(&l.mu)
	return l, nil
}

// MustNew is New but panics on an invalid capacity.
func MustNew(global int) *Limiter {
	l, err := New(global)
	if err != nil {
		panic(err)
	}
	return l
}

// SetKeyLimit installs a per key capacity. A capacity of zero or less
// removes the key specific limit.
func (l *Limiter) SetKeyLimit(key string, capacity int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if capacity <= 0 {
		delete(l.perKey, key)
	} else {
		l.perKey[key] = capacity
	}
	// Raising or clearing a key limit may unblock a queued waiter.
	l.cond.Broadcast()
}

// KeyLimit reports the configured per key capacity, if any.
func (l *Limiter) KeyLimit(key string) (int, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	capacity, ok := l.perKey[key]
	return capacity, ok
}

// Global reports the global capacity.
func (l *Limiter) Global() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.global
}

// InUse reports how many tokens are currently held.
func (l *Limiter) InUse() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.inUse
}

// Available reports how many global tokens are still free.
func (l *Limiter) Available() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.global - l.inUse
}

// InUseFor reports how many tokens the given key holds.
func (l *Limiter) InUseFor(key string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.keyInUse[key]
}

// TryAcquire takes one token for key. It returns a *BusyError when
// either the global or the key budget is exhausted. The global budget
// is always enforced, even when a per key limit is configured, so a
// wide per key limit can never punch through the global ceiling.
func (l *Limiter) TryAcquire(key string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	// The global budget caps every acquire, regardless of any per key
	// limit. Checking it first keeps the wide-per-key case honest.
	if l.inUse >= l.global {
		l.rejected++
		return &BusyError{Key: key, Capacity: l.global}
	}
	if capacity, ok := l.perKey[key]; ok && l.keyInUse[key] >= capacity {
		l.rejected++
		return &BusyError{Key: key, Capacity: capacity}
	}
	l.inUse++
	l.keyInUse[key]++
	l.acquired++
	return nil
}

// Acquire blocks until a token is available for key or ctx is cancelled.
// It is the queueing counterpart of TryAcquire: a caller that waits for
// a token frees up is never reported as rejected, so blocked waiters
// cannot inflate the rejected counter the way a tight TryAcquire retry
// loop does. It returns nil on success or ctx.Err() on cancellation.
func (l *Limiter) Acquire(ctx context.Context, key string) error {
	// Stop notification: when the context is done, wake the cond so the
	// waiter can observe ctx.Err() and return instead of blocking
	// forever. The goroutine exits as soon as ctx is cancelled.
	stop := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			l.mu.Lock()
			l.cond.Broadcast()
			l.mu.Unlock()
		case <-stop:
		}
	}()
	defer close(stop)

	l.mu.Lock()
	defer l.mu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if l.inUse < l.global {
			if capacity, ok := l.perKey[key]; ok && l.keyInUse[key] >= capacity {
				// Per key limit saturated: this waiter would never
				// progress via a global release alone, so keep waiting
				// (a Release for this key will broadcast). This path
				// still never touches the rejected counter.
				l.cond.Wait()
				continue
			}
			l.inUse++
			l.keyInUse[key]++
			l.acquired++
			return nil
		}
		l.cond.Wait()
	}
}

// Release returns one token previously acquired for key.
func (l *Limiter) Release(key string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.keyInUse[key] <= 0 || l.inUse <= 0 {
		return ErrNotHeld
	}
	l.keyInUse[key]--
	if l.keyInUse[key] == 0 {
		delete(l.keyInUse, key)
	}
	l.inUse--
	// A free token may unblock a queued Acquire waiter. Broadcast rather
	// than Signal: per key waiters must also re-check their own budget.
	l.cond.Broadcast()
	return nil
}

// Stats summarises limiter activity.
type Stats struct {
	Global    int            `json:"global"`
	InUse     int            `json:"in_use"`
	Acquired  uint64         `json:"acquired"`
	Rejected  uint64         `json:"rejected"`
	PerKey    map[string]int `json:"per_key,omitempty"`
	KeyLimits map[string]int `json:"key_limits,omitempty"`
}

// Stats returns a copy of the limiter counters.
func (l *Limiter) Stats() Stats {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := Stats{
		Global:   l.global,
		InUse:    l.inUse,
		Acquired: l.acquired,
		Rejected: l.rejected,
	}
	if len(l.keyInUse) > 0 {
		out.PerKey = make(map[string]int, len(l.keyInUse))
		for key, value := range l.keyInUse {
			out.PerKey[key] = value
		}
	}
	if len(l.perKey) > 0 {
		out.KeyLimits = make(map[string]int, len(l.perKey))
		for key, value := range l.perKey {
			out.KeyLimits[key] = value
		}
	}
	return out
}

// Keys lists the keys that currently hold at least one token.
func (l *Limiter) Keys() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, 0, len(l.keyInUse))
	for key := range l.keyInUse {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

// Resize changes the global capacity. Tokens already handed out are not
// revoked, so the limiter may temporarily sit above the new capacity.
func (l *Limiter) Resize(global int) error {
	if global <= 0 {
		return ErrBadCapacity
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.global = global
	// A larger capacity may let a queued Acquire proceed.
	l.cond.Broadcast()
	return nil
}
