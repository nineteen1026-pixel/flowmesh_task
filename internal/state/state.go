// Package state holds the task/run lifecycle state machine together with
// the table of legal transitions.
package state

import (
	"errors"
	"fmt"
	"sort"
)

// State is a lifecycle position of a run or of a single task inside a run.
type State string

// The complete set of lifecycle states.
const (
	Pending   State = "pending"
	Ready     State = "ready"
	Running   State = "running"
	Succeeded State = "succeeded"
	Failed    State = "failed"
	Skipped   State = "skipped"
	Cancelled State = "cancelled"
)

// transitions maps every state to the states it may legally move to.
var transitions = map[State][]State{
	Pending:   {Ready, Skipped, Cancelled},
	Ready:     {Running, Skipped, Cancelled},
	Running:   {Succeeded, Failed, Cancelled, Ready},
	Succeeded: {},
	Failed:    {},
	Skipped:   {},
	Cancelled: {},
}

// order gives states a stable presentation order.
var order = []State{Pending, Ready, Running, Succeeded, Failed, Skipped, Cancelled}

// ErrIllegalTransition classifies every rejected transition. Callers use
// errors.Is to recognise a transition failure without depending on the
// concrete error type.
var ErrIllegalTransition = errors.New("state: illegal transition")

// TransitionError reports an attempt to move between two states that the
// state machine does not connect.
type TransitionError struct {
	From State
	To   State
}

func (e *TransitionError) Error() string {
	return fmt.Sprintf("state: illegal transition %s -> %s", e.From, e.To)
}

// Unwrap ties the concrete error to the ErrIllegalTransition sentinel.
func (e *TransitionError) Unwrap() error { return ErrIllegalTransition }

// UnknownStateError reports a value that is not part of the state set.
type UnknownStateError struct {
	Value string
}

func (e *UnknownStateError) Error() string {
	return fmt.Sprintf("state: unknown state %q", e.Value)
}

// All returns every state in presentation order.
func All() []State {
	out := make([]State, len(order))
	copy(out, order)
	return out
}

// Valid reports whether s is a known state.
func Valid(s State) bool {
	_, ok := transitions[s]
	return ok
}

// Parse converts a string into a State, rejecting unknown values.
func Parse(v string) (State, error) {
	s := State(v)
	if !Valid(s) {
		return "", &UnknownStateError{Value: v}
	}
	return s, nil
}

// Terminal reports whether s admits no further transition.
func Terminal(s State) bool {
	next, ok := transitions[s]
	return ok && len(next) == 0
}

// Active reports whether s describes work that is still in flight.
func Active(s State) bool {
	return s == Pending || s == Ready || s == Running
}

// Successful reports whether s is a non-failing terminal state.
func Successful(s State) bool {
	return s == Succeeded || s == Skipped
}

// Next lists the states reachable from s in one step.
func Next(s State) []State {
	next, ok := transitions[s]
	if !ok {
		return nil
	}
	out := make([]State, len(next))
	copy(out, next)
	sort.SliceStable(out, func(i, j int) bool { return rank(out[i]) < rank(out[j]) })
	return out
}

// CanAdvance reports whether from -> to is a legal transition.
func CanAdvance(from, to State) bool {
	next, ok := transitions[from]
	if !ok {
		return false
	}
	for _, candidate := range next {
		if candidate == to {
			return true
		}
	}
	return false
}

// Advance validates a transition and returns the resulting state. Both
// endpoints must be known states and the edge must exist in the table.
func Advance(from, to State) (State, error) {
	if !Valid(from) {
		return from, &UnknownStateError{Value: string(from)}
	}
	if !Valid(to) {
		return from, &UnknownStateError{Value: string(to)}
	}
	if !CanAdvance(from, to) {
		return from, &TransitionError{From: from, To: to}
	}
	return to, nil
}

// Aggregate folds the states of individual tasks into the state of the
// run that owns them. An empty input aggregates to Succeeded because a
// workflow with no work left is finished.
func Aggregate(states []State) State {
	if len(states) == 0 {
		return Succeeded
	}
	var running, pending, failed, cancelled int
	for _, s := range states {
		switch {
		case s == Failed:
			failed++
		case s == Cancelled:
			cancelled++
		case s == Running || s == Ready:
			running++
		case s == Pending:
			pending++
		}
	}
	switch {
	case running > 0:
		return Running
	case failed > 0:
		return Failed
	case cancelled > 0:
		return Cancelled
	case pending > 0:
		return Pending
	default:
		return Succeeded
	}
}

func rank(s State) int {
	for i, candidate := range order {
		if candidate == s {
			return i
		}
	}
	return len(order)
}
