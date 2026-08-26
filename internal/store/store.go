// Package store keeps the most recent run snapshots in memory, ordered
// from newest to oldest, with a bounded capacity that evicts the oldest
// entry once the limit is reached.
package store

import (
	"errors"
	"fmt"
	"sort"
	"sync"

	"flowmesh/internal/codec"
	"flowmesh/internal/model"
	"flowmesh/internal/state"
)

// ErrBadCapacity is returned when a store is built with a non positive
// capacity.
var ErrBadCapacity = errors.New("store: capacity must be > 0")

// ErrEmptyID is returned when a run without an identifier is saved.
var ErrEmptyID = errors.New("store: run id must not be empty")

// ErrNilRun is returned when a nil run is saved.
var ErrNilRun = errors.New("store: run must not be nil")

// NotFoundError reports a lookup for an unknown run.
type NotFoundError struct {
	ID string
}

func (e *NotFoundError) Error() string {
	return fmt.Sprintf("store: run %q not found", e.ID)
}

// Memory is a bounded in-memory run store. It is safe for concurrent
// use and stores defensive copies so callers cannot mutate its state.
type Memory struct {
	mu       sync.RWMutex
	capacity int
	runs     map[string]*model.Run
	order    []string
	evicted  uint64
	saves    uint64
}

// NewMemory builds a store with the given capacity.
func NewMemory(capacity int) (*Memory, error) {
	if capacity <= 0 {
		return nil, ErrBadCapacity
	}
	return &Memory{capacity: capacity, runs: make(map[string]*model.Run)}, nil
}

// MustNewMemory is NewMemory but panics on an invalid capacity.
func MustNewMemory(capacity int) *Memory {
	s, err := NewMemory(capacity)
	if err != nil {
		panic(err)
	}
	return s
}

// Capacity reports the maximum number of retained runs.
func (m *Memory) Capacity() int { return m.capacity }

// Len reports how many runs are stored.
func (m *Memory) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.runs)
}

// Evicted reports how many runs were dropped to stay within capacity.
func (m *Memory) Evicted() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.evicted
}

// Saves reports how many successful Save calls the store handled.
func (m *Memory) Saves() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.saves
}

// Save inserts or updates a run. Updating an existing run keeps its
// position in the insertion order.
func (m *Memory) Save(run *model.Run) error {
	if run == nil {
		return ErrNilRun
	}
	if run.ID == "" {
		return ErrEmptyID
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.runs[run.ID]; !ok {
		m.order = append(m.order, run.ID)
	}
	m.runs[run.ID] = run.Clone()
	m.saves++
	m.evictLocked()
	return nil
}

// Get returns a copy of the run with the given id.
func (m *Memory) Get(id string) (*model.Run, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	run, ok := m.runs[id]
	if !ok {
		return nil, &NotFoundError{ID: id}
	}
	return run.Clone(), nil
}

// Has reports whether a run is stored.
func (m *Memory) Has(id string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.runs[id]
	return ok
}

// List returns every run, newest first.
func (m *Memory) List() []*model.Run {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*model.Run, 0, len(m.order))
	for i := len(m.order) - 1; i >= 0; i-- {
		if run, ok := m.runs[m.order[i]]; ok {
			out = append(out, run.Clone())
		}
	}
	return out
}

// IDs lists stored run identifiers, newest first.
func (m *Memory) IDs() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, 0, len(m.order))
	for i := len(m.order) - 1; i >= 0; i-- {
		out = append(out, m.order[i])
	}
	return out
}

// ByState returns the runs currently in the given state, newest first.
func (m *Memory) ByState(s state.State) []*model.Run {
	all := m.List()
	out := make([]*model.Run, 0, len(all))
	for _, run := range all {
		if run.State == s {
			out = append(out, run)
		}
	}
	return out
}

// ByWorkflow returns the runs of a single workflow, newest first.
func (m *Memory) ByWorkflow(name string) []*model.Run {
	all := m.List()
	out := make([]*model.Run, 0, len(all))
	for _, run := range all {
		if run.Workflow == name {
			out = append(out, run)
		}
	}
	return out
}

// Page returns the half open slice [from, to) of the newest first list
// together with the total number of runs.
func (m *Memory) Page(from, to int) ([]*model.Run, int) {
	all := m.List()
	total := len(all)
	if from < 0 {
		from = 0
	}
	if to > total {
		to = total
	}
	if from >= to {
		return nil, total
	}
	return all[from:to], total
}

// Import decodes a batch of encoded snapshots and stores every run they
// carry. It reports how many runs were stored and stops at the first
// snapshot it cannot accept.
func (m *Memory) Import(payloads [][]byte) (int, error) {
	saved := 0
	for i, payload := range payloads {
		run, err := codec.Decode(payload)
		if err != nil {
			return saved, fmt.Errorf("store: decode snapshot %d: %w", i, err)
		}
		if err := m.Save(run); err != nil {
			return saved, fmt.Errorf("store: save snapshot %d: %w", i, err)
		}
		saved++
	}
	return saved, nil
}

// After returns up to limit runs that follow the run with the given id
// in the newest first order. The anchor id itself is never included in
// the result, so paging from one batch's last id to the next visits
// every run exactly once. It reports false when the id is unknown.
func (m *Memory) After(id string, limit int) ([]*model.Run, bool) {
	if limit <= 0 {
		return nil, false
	}
	all := m.List()
	for i, run := range all {
		if run.ID != id {
			continue
		}
		// Start strictly after the anchor so the anchor is not repeated.
		from := i + 1
		if from >= len(all) {
			return nil, true
		}
		to := from + limit
		if to > len(all) {
			to = len(all)
		}
		return all[from:to], true
	}
	return nil, false
}

// Delete removes a run and reports whether it existed.
func (m *Memory) Delete(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.runs[id]; !ok {
		return false
	}
	delete(m.runs, id)
	m.removeFromOrderLocked(id)
	return true
}

// Counts reports how many runs sit in each state.
func (m *Memory) Counts() map[state.State]int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[state.State]int, len(state.All()))
	for _, s := range state.All() {
		out[s] = 0
	}
	for _, run := range m.runs {
		out[run.State]++
	}
	return out
}

// Oldest returns the least recently inserted run.
func (m *Memory) Oldest() (*model.Run, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, id := range m.order {
		if run, ok := m.runs[id]; ok {
			return run.Clone(), true
		}
	}
	return nil, false
}

// Newest returns the most recently inserted run.
func (m *Memory) Newest() (*model.Run, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for i := len(m.order) - 1; i >= 0; i-- {
		if run, ok := m.runs[m.order[i]]; ok {
			return run.Clone(), true
		}
	}
	return nil, false
}

// Workflows lists the distinct workflow names present in the store.
func (m *Memory) Workflows() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	seen := make(map[string]bool, len(m.runs))
	out := make([]string, 0, len(m.runs))
	for _, run := range m.runs {
		if seen[run.Workflow] {
			continue
		}
		seen[run.Workflow] = true
		out = append(out, run.Workflow)
	}
	sort.Strings(out)
	return out
}

// Reset removes every run while keeping the configured capacity.
func (m *Memory) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.runs = make(map[string]*model.Run)
	m.order = nil
}

func (m *Memory) evictLocked() {
	for len(m.runs) > m.capacity && len(m.order) > 0 {
		oldest := m.order[0]
		m.order = m.order[1:]
		if _, ok := m.runs[oldest]; ok {
			delete(m.runs, oldest)
			m.evicted++
		}
	}
}

func (m *Memory) removeFromOrderLocked(id string) {
	for i, existing := range m.order {
		if existing == id {
			m.order = append(m.order[:i], m.order[i+1:]...)
			return
		}
	}
}
