// Package logbuf implements the bounded ring buffer that keeps the most
// recent run log lines in memory for the operator view.
package logbuf

import (
	"errors"
	"strings"
	"sync"
	"time"

	"flowmesh/internal/clock"
)

// ErrBadCapacity is returned when a buffer is built with a non positive
// capacity.
var ErrBadCapacity = errors.New("logbuf: capacity must be > 0")

// Level classifies the severity of a log entry.
type Level string

// The supported severities.
const (
	LevelDebug Level = "debug"
	LevelInfo  Level = "info"
	LevelWarn  Level = "warn"
	LevelError Level = "error"
)

// severity orders levels so that filtering by minimum level works.
var severity = map[Level]int{
	LevelDebug: 0,
	LevelInfo:  1,
	LevelWarn:  2,
	LevelError: 3,
}

// ValidLevel reports whether l is a known severity.
func ValidLevel(l Level) bool {
	_, ok := severity[l]
	return ok
}

// Levels lists the severities from least to most severe.
func Levels() []Level {
	return []Level{LevelDebug, LevelInfo, LevelWarn, LevelError}
}

// AtLeast reports whether l is at least as severe as floor.
func AtLeast(l, floor Level) bool {
	lv, ok := severity[l]
	if !ok {
		return false
	}
	mv, ok := severity[floor]
	if !ok {
		return true
	}
	return lv >= mv
}

// Entry is one buffered log line.
type Entry struct {
	Seq     uint64    `json:"seq"`
	At      time.Time `json:"at"`
	Level   Level     `json:"level"`
	RunID   string    `json:"run_id,omitempty"`
	TaskID  string    `json:"task_id,omitempty"`
	Message string    `json:"message"`
}

// Ring is a fixed size circular buffer of log entries. The oldest entry
// is evicted once the buffer is full.
type Ring struct {
	mu      sync.RWMutex
	clock   clock.Clock
	entries []Entry
	start   int
	size    int
	seq     uint64
	evicted uint64
}

// New builds a ring with the given capacity.
func New(c clock.Clock, capacity int) (*Ring, error) {
	if capacity <= 0 {
		return nil, ErrBadCapacity
	}
	if c == nil {
		c = clock.System()
	}
	return &Ring{clock: c, entries: make([]Entry, capacity)}, nil
}

// MustNew is New but panics on an invalid capacity.
func MustNew(c clock.Clock, capacity int) *Ring {
	r, err := New(c, capacity)
	if err != nil {
		panic(err)
	}
	return r
}

// Capacity reports the maximum number of retained entries.
func (r *Ring) Capacity() int { return len(r.entries) }

// Len reports how many entries are currently buffered.
func (r *Ring) Len() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.size
}

// Evicted reports how many entries were dropped to make room.
func (r *Ring) Evicted() uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.evicted
}

// Append writes an entry, stamping sequence and time.
func (r *Ring) Append(level Level, runID, taskID, message string) Entry {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seq++
	entry := Entry{
		Seq:     r.seq,
		At:      r.clock.Now(),
		Level:   level,
		RunID:   runID,
		TaskID:  taskID,
		Message: message,
	}
	capacity := len(r.entries)
	if r.size < capacity {
		r.entries[(r.start+r.size)%capacity] = entry
		r.size++
		return entry
	}
	r.entries[r.start] = entry
	r.start = (r.start + 1) % capacity
	r.evicted++
	return entry
}

// Infof appends an info level entry.
func (r *Ring) Infof(runID, taskID, message string) Entry {
	return r.Append(LevelInfo, runID, taskID, message)
}

// Errorf appends an error level entry.
func (r *Ring) Errorf(runID, taskID, message string) Entry {
	return r.Append(LevelError, runID, taskID, message)
}

// All returns every buffered entry from oldest to newest.
func (r *Ring) All() []Entry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.snapshotLocked()
}

// Tail returns at most n newest entries, oldest first.
func (r *Ring) Tail(n int) []Entry {
	if n <= 0 {
		return nil
	}
	all := r.All()
	if len(all) <= n {
		return all
	}
	return all[len(all)-n:]
}

// Filter describes a query over the buffer.
type Filter struct {
	RunID    string
	TaskID   string
	MinLevel Level
	Contains string
	SinceSeq uint64
}

// Match reports whether an entry satisfies the filter.
func (f Filter) Match(e Entry) bool {
	if f.RunID != "" && e.RunID != f.RunID {
		return false
	}
	if f.TaskID != "" && e.TaskID != f.TaskID {
		return false
	}
	if f.MinLevel != "" && !AtLeast(e.Level, f.MinLevel) {
		return false
	}
	if f.SinceSeq > 0 && e.Seq <= f.SinceSeq {
		return false
	}
	if f.Contains != "" && !strings.Contains(e.Message, f.Contains) {
		return false
	}
	return true
}

// Query returns the entries matching f, oldest first.
func (r *Ring) Query(f Filter) []Entry {
	all := r.All()
	out := make([]Entry, 0, len(all))
	for _, entry := range all {
		if f.Match(entry) {
			out = append(out, entry)
		}
	}
	return out
}

// Newest returns the entries matching f, newest first. It is the order the
// operator view reads log pages in.
func (r *Ring) Newest(f Filter) []Entry {
	matched := r.Query(f)
	out := make([]Entry, 0, len(matched))
	for i := len(matched) - 1; i >= 0; i-- {
		out = append(out, matched[i])
	}
	return out
}

// ByRun returns the entries belonging to a single run.
func (r *Ring) ByRun(runID string) []Entry {
	return r.Query(Filter{RunID: runID})
}

// Reset empties the buffer while keeping its capacity and counters.
func (r *Ring) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.start = 0
	r.size = 0
}

func (r *Ring) snapshotLocked() []Entry {
	out := make([]Entry, 0, r.size)
	capacity := len(r.entries)
	for i := 0; i < r.size; i++ {
		out = append(out, r.entries[(r.start+i)%capacity])
	}
	return out
}
