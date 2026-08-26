// Package registry maps task types to the handlers that execute them.
package registry

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"

	"flowmesh/internal/model"
)

// ErrEmptyType is returned when a handler is registered under a blank
// type name.
var ErrEmptyType = errors.New("registry: type must not be empty")

// ErrNilHandler is returned when a nil handler is registered.
var ErrNilHandler = errors.New("registry: handler must not be nil")

// DuplicateError reports a type registered twice.
type DuplicateError struct {
	Type string
}

func (e *DuplicateError) Error() string {
	return fmt.Sprintf("registry: handler for %q already registered", e.Type)
}

// NotFoundError reports a lookup that matched neither a registered type
// nor a default handler.
type NotFoundError struct {
	Type string
}

func (e *NotFoundError) Error() string {
	return fmt.Sprintf("registry: no handler for %q", e.Type)
}

// Result is what a handler reports back to the scheduler.
type Result struct {
	// Output is an optional value published as a run variable named
	// after the task.
	Output string
	// Note is a short human readable summary recorded in the log.
	Note string
}

// Handler executes one task attempt.
type Handler interface {
	Execute(ctx context.Context, task model.Task, attempt int) (Result, error)
}

// HandlerFunc adapts a function to the Handler interface.
type HandlerFunc func(ctx context.Context, task model.Task, attempt int) (Result, error)

// Execute implements Handler.
func (f HandlerFunc) Execute(ctx context.Context, task model.Task, attempt int) (Result, error) {
	return f(ctx, task, attempt)
}

// Registry stores handlers keyed by task type.
type Registry struct {
	mu       sync.RWMutex
	handlers map[string]Handler
	fallback Handler
}

// New builds an empty registry.
func New() *Registry {
	return &Registry{handlers: make(map[string]Handler)}
}

// Register installs a handler for a type. Re-registering a type is an
// error; use Replace to overwrite deliberately.
func (r *Registry) Register(kind string, h Handler) error {
	if kind == "" {
		return ErrEmptyType
	}
	if h == nil {
		return ErrNilHandler
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.handlers[kind]; ok {
		return &DuplicateError{Type: kind}
	}
	r.handlers[kind] = h
	return nil
}

// RegisterFunc registers a plain function as a handler.
func (r *Registry) RegisterFunc(kind string, f HandlerFunc) error {
	if f == nil {
		return ErrNilHandler
	}
	return r.Register(kind, f)
}

// Table declares a whole handler set in one place, keyed by task type.
type Table map[string]Handler

// RegisterTable installs every entry of t in sorted type order. It stops at
// the first entry it cannot install and reports why. A nil handler is an
// invalid entry and is rejected here rather than silently skipped, so the
// caller learns at registration time instead of discovering a missing type
// when the workflow runs.
func (r *Registry) RegisterTable(t Table) error {
	kinds := make([]string, 0, len(t))
	for kind := range t {
		kinds = append(kinds, kind)
	}
	sort.Strings(kinds)
	for _, kind := range kinds {
		h := t[kind]
		if h == nil {
			return fmt.Errorf("%w: %s", ErrNilHandler, kind)
		}
		if err := r.Register(kind, h); err != nil {
			return err
		}
	}
	return nil
}

// Replace installs a handler for a type, overwriting any existing one.
func (r *Registry) Replace(kind string, h Handler) error {
	if kind == "" {
		return ErrEmptyType
	}
	if h == nil {
		return ErrNilHandler
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.handlers[kind] = h
	return nil
}

// SetDefault installs the handler used for unregistered types. Passing
// nil removes the default.
func (r *Registry) SetDefault(h Handler) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fallback = h
}

// Lookup resolves a handler, falling back to the default handler.
func (r *Registry) Lookup(kind string) (Handler, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if h, ok := r.handlers[kind]; ok {
		return h, nil
	}
	if r.fallback != nil {
		return r.fallback, nil
	}
	return nil, &NotFoundError{Type: kind}
}

// Has reports whether a type has an explicitly registered handler.
func (r *Registry) Has(kind string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.handlers[kind]
	return ok
}

// HasDefault reports whether a fallback handler is installed.
func (r *Registry) HasDefault() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.fallback != nil
}

// Types lists the registered type names in sorted order.
func (r *Registry) Types() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.handlers))
	for kind := range r.handlers {
		out = append(out, kind)
	}
	sort.Strings(out)
	return out
}

// Len reports how many explicit handlers are registered.
func (r *Registry) Len() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.handlers)
}

// Unregister removes a handler and reports whether it existed.
func (r *Registry) Unregister(kind string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.handlers[kind]; !ok {
		return false
	}
	delete(r.handlers, kind)
	return true
}

// Missing lists the workflow task types that cannot be resolved. It
// returns nil when a default handler is installed.
func (r *Registry) Missing(wf *model.Workflow) []string {
	if wf == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.fallback != nil {
		return nil
	}
	seen := make(map[string]bool)
	var out []string
	for _, task := range wf.Tasks {
		if _, ok := r.handlers[task.Type]; ok || seen[task.Type] {
			continue
		}
		seen[task.Type] = true
		out = append(out, task.Type)
	}
	sort.Strings(out)
	return out
}
