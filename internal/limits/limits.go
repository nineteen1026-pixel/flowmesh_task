// Package limits implements the concurrency guard used by the
// scheduler: a global token budget plus optional per task type budgets.
package limits

import (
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
// concurrent use. Acquire never blocks: it either hands out a token or
// reports that the budget is exhausted.
type Limiter struct {
	mu       sync.Mutex
	global   int
	inUse    int
	perKey   map[string]int
	keyInUse map[string]int
	acquired uint64
	rejected uint64
}

// New builds a limiter with the given global capacity.
func New(global int) (*Limiter, error) {
	if global <= 0 {
		return nil, ErrBadCapacity
	}
	return &Limiter{
		global:   global,
		perKey:   make(map[string]int),
		keyInUse: make(map[string]int),
	}, nil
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
		return
	}
	l.perKey[key] = capacity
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
// either the global or the key budget is exhausted.
func (l *Limiter) TryAcquire(key string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if capacity, ok := l.perKey[key]; ok {
		if l.keyInUse[key] >= capacity {
			l.rejected++
			return &BusyError{Key: key, Capacity: capacity}
		}
	} else if l.inUse >= l.global {
		l.rejected++
		return &BusyError{Key: key, Capacity: l.global}
	}
	l.inUse++
	l.keyInUse[key]++
	l.acquired++
	return nil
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
	return nil
}
