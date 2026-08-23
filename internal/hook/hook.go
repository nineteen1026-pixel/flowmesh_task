// Package hook implements the ordered lifecycle callbacks that observers
// attach to a run. Hooks execute in registration order per phase and
// their errors are aggregated rather than swallowed.
package hook

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"

	"flowmesh/internal/model"
)

// Phase identifies a point in the run lifecycle.
type Phase string

// The lifecycle phases hooks may attach to.
const (
	PhaseRunStart  Phase = "run.start"
	PhaseRunEnd    Phase = "run.end"
	PhaseTaskStart Phase = "task.start"
	PhaseTaskEnd   Phase = "task.end"
)

// Phases lists every known phase in lifecycle order.
func Phases() []Phase {
	return []Phase{PhaseRunStart, PhaseTaskStart, PhaseTaskEnd, PhaseRunEnd}
}

// ErrUnknownPhase is returned when an unknown phase is used.
var ErrUnknownPhase = errors.New("hook: unknown phase")

// ErrNilHook is returned when a nil hook is registered.
var ErrNilHook = errors.New("hook: hook must not be nil")

// ErrEmptyName is returned when a hook is registered without a name.
var ErrEmptyName = errors.New("hook: name must not be empty")

// Context carries the data a hook may inspect.
type Context struct {
	Phase    Phase
	Run      *model.Run
	TaskName string
	Attempt  int
	Err      error
}

// Hook is a single lifecycle callback.
type Hook interface {
	Run(ctx context.Context, hc Context) error
}

// Func adapts a plain function to the Hook interface.
type Func func(ctx context.Context, hc Context) error

// Run implements Hook.
func (f Func) Run(ctx context.Context, hc Context) error { return f(ctx, hc) }

// FailureError reports the failure of a single named hook.
type FailureError struct {
	Phase Phase
	Name  string
	Err   error
}

func (e *FailureError) Error() string {
	return fmt.Sprintf("hook: %s hook %q failed: %v", e.Phase, e.Name, e.Err)
}

// Unwrap exposes the underlying cause.
func (e *FailureError) Unwrap() error { return e.Err }

// MultiError aggregates the failures of one phase.
type MultiError struct {
	Phase  Phase
	Errors []error
}

func (e *MultiError) Error() string {
	parts := make([]string, 0, len(e.Errors))
	for _, err := range e.Errors {
		parts = append(parts, err.Error())
	}
	return fmt.Sprintf("hook: %d failure(s) in phase %s: %s",
		len(e.Errors), e.Phase, strings.Join(parts, "; "))
}

// Unwrap exposes the aggregated errors.
func (e *MultiError) Unwrap() []error { return e.Errors }

type entry struct {
	name string
	hook Hook
}

// Chain stores hooks per phase, preserving registration order.
type Chain struct {
	mu     sync.RWMutex
	phases map[Phase][]entry
}

// NewChain builds an empty chain.
func NewChain() *Chain {
	return &Chain{phases: make(map[Phase][]entry)}
}

// Register appends a hook to a phase.
func (c *Chain) Register(phase Phase, name string, h Hook) error {
	if !validPhase(phase) {
		return fmt.Errorf("%w: %s", ErrUnknownPhase, phase)
	}
	if name == "" {
		return ErrEmptyName
	}
	if h == nil {
		return ErrNilHook
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.phases[phase] = append(c.phases[phase], entry{name: name, hook: h})
	return nil
}

// RegisterFunc appends a function hook to a phase.
func (c *Chain) RegisterFunc(phase Phase, name string, f Func) error {
	if f == nil {
		return ErrNilHook
	}
	return c.Register(phase, name, f)
}

// Len reports how many hooks a phase holds.
func (c *Chain) Len(phase Phase) int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.phases[phase])
}

// Names lists the hook names of a phase in registration order.
func (c *Chain) Names(phase Phase) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]string, 0, len(c.phases[phase]))
	for _, e := range c.phases[phase] {
		out = append(out, e.name)
	}
	return out
}

// Remove deletes every hook registered under a name across all phases
// and reports how many were removed.
func (c *Chain) Remove(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	removed := 0
	for phase, entries := range c.phases {
		kept := entries[:0]
		for _, e := range entries {
			if e.name == name {
				removed++
				continue
			}
			kept = append(kept, e)
		}
		c.phases[phase] = kept
	}
	return removed
}

// Fire runs every hook of a phase in order. All hooks run even when an
// earlier one fails; the failures are aggregated into a *MultiError.
func (c *Chain) Fire(ctx context.Context, hc Context) error {
	if !validPhase(hc.Phase) {
		return fmt.Errorf("%w: %s", ErrUnknownPhase, hc.Phase)
	}
	c.mu.RLock()
	entries := append([]entry(nil), c.phases[hc.Phase]...)
	c.mu.RUnlock()

	var failures []error
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			failures = append(failures, &FailureError{Phase: hc.Phase, Name: e.name, Err: err})
			break
		}
		if err := e.hook.Run(ctx, hc); err != nil {
			failures = append(failures, &FailureError{Phase: hc.Phase, Name: e.name, Err: err})
		}
	}
	if len(failures) == 0 {
		return nil
	}
	return &MultiError{Phase: hc.Phase, Errors: failures}
}

// RegisteredPhases lists the phases that hold at least one hook.
func (c *Chain) RegisteredPhases() []Phase {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]Phase, 0, len(c.phases))
	for phase, entries := range c.phases {
		if len(entries) > 0 {
			out = append(out, phase)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// Total reports the number of hooks registered across every phase.
func (c *Chain) Total() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	total := 0
	for _, entries := range c.phases {
		total += len(entries)
	}
	return total
}

func validPhase(p Phase) bool {
	for _, known := range Phases() {
		if known == p {
			return true
		}
	}
	return false
}
