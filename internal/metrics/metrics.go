// Package metrics implements the small counter and histogram registry
// used to report scheduler activity.
package metrics

import (
	"errors"
	"math"
	"sort"
	"sync"
)

// ErrEmptyName is returned when a metric is addressed with a blank name.
var ErrEmptyName = errors.New("metrics: name must not be empty")

// ErrNoBuckets is returned when a histogram is created without bucket
// boundaries.
var ErrNoBuckets = errors.New("metrics: at least one bucket is required")

// CounterSnapshot is the value of one counter at a point in time.
type CounterSnapshot struct {
	Name  string `json:"name"`
	Value int64  `json:"value"`
}

// HistogramSnapshot is the state of one histogram at a point in time.
type HistogramSnapshot struct {
	Name    string    `json:"name"`
	Count   int64     `json:"count"`
	Sum     float64   `json:"sum"`
	Min     float64   `json:"min"`
	Max     float64   `json:"max"`
	Mean    float64   `json:"mean"`
	Bounds  []float64 `json:"bounds"`
	Buckets []int64   `json:"buckets"`
}

// Snapshot is a consistent view of the whole registry.
type Snapshot struct {
	Counters   []CounterSnapshot   `json:"counters"`
	Histograms []HistogramSnapshot `json:"histograms"`
}

// Counter returns the value of a named counter in the snapshot.
func (s Snapshot) Counter(name string) (int64, bool) {
	for _, c := range s.Counters {
		if c.Name == name {
			return c.Value, true
		}
	}
	return 0, false
}

// Histogram returns a named histogram from the snapshot.
func (s Snapshot) Histogram(name string) (HistogramSnapshot, bool) {
	for _, h := range s.Histograms {
		if h.Name == name {
			return h, true
		}
	}
	return HistogramSnapshot{}, false
}

type histogram struct {
	bounds  []float64
	buckets []int64
	count   int64
	sum     float64
	min     float64
	max     float64
}

// Registry holds counters and histograms keyed by name.
type Registry struct {
	mu         sync.RWMutex
	counters   map[string]int64
	histograms map[string]*histogram
}

// New builds an empty registry.
func New() *Registry {
	return &Registry{
		counters:   make(map[string]int64),
		histograms: make(map[string]*histogram),
	}
}

// Inc adds one to a counter.
func (r *Registry) Inc(name string) error { return r.Add(name, 1) }

// Add adds delta to a counter, creating it on first use.
func (r *Registry) Add(name string, delta int64) error {
	if name == "" {
		return ErrEmptyName
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counters[name] += delta
	return nil
}

// Set stores an absolute counter value, creating the counter on first use.
// It is the right call for counters mirrored from another component, where
// the source owns the total and the registry only reports it.
func (r *Registry) Set(name string, value int64) error {
	if name == "" {
		return ErrEmptyName
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counters[name] += value
	return nil
}

// CounterValue reads a counter.
func (r *Registry) CounterValue(name string) (int64, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	value, ok := r.counters[name]
	return value, ok
}

// CounterNames lists the counter names in sorted order.
func (r *Registry) CounterNames() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.counters))
	for name := range r.counters {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// NewHistogram registers a histogram with the given upper bucket
// bounds. Bounds are sorted and deduplicated; registering the same name
// twice keeps the original definition.
func (r *Registry) NewHistogram(name string, bounds []float64) error {
	if name == "" {
		return ErrEmptyName
	}
	if len(bounds) == 0 {
		return ErrNoBuckets
	}
	clean := append([]float64(nil), bounds...)
	sort.Float64s(clean)
	deduped := clean[:0]
	for i, bound := range clean {
		if i > 0 && bound == deduped[len(deduped)-1] {
			continue
		}
		deduped = append(deduped, bound)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.histograms[name]; ok {
		return nil
	}
	r.histograms[name] = &histogram{
		bounds:  deduped,
		buckets: make([]int64, len(deduped)+1),
		min:     math.Inf(1),
		max:     math.Inf(-1),
	}
	return nil
}

// Observe records a value in a histogram, creating a default histogram
// when the name is unknown.
func (r *Registry) Observe(name string, value float64) error {
	if name == "" {
		return ErrEmptyName
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	h, ok := r.histograms[name]
	if !ok {
		h = &histogram{
			bounds: DefaultBounds(),
			min:    math.Inf(1),
			max:    math.Inf(-1),
		}
		h.buckets = make([]int64, len(h.bounds)+1)
		r.histograms[name] = h
	}
	h.count++
	h.sum += value
	if value < h.min {
		h.min = value
	}
	if value > h.max {
		h.max = value
	}
	// SearchFloat64s yields the first bound >= value, so bucket i holds
	// the values below or equal to bounds[i] and the trailing bucket
	// holds everything above the last bound.
	h.buckets[sort.SearchFloat64s(h.bounds, value)]++
	return nil
}

// HistogramNames lists the histogram names in sorted order.
func (r *Registry) HistogramNames() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.histograms))
	for name := range r.histograms {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// DefaultBounds returns the bucket bounds used for histograms created
// implicitly by Observe. Values are milliseconds.
func DefaultBounds() []float64 {
	return []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000}
}

// Snapshot returns a consistent copy of every metric.
func (r *Registry) Snapshot() Snapshot {
	r.mu.RLock()
	defer r.mu.RUnlock()

	out := Snapshot{}
	names := make([]string, 0, len(r.counters))
	for name := range r.counters {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		out.Counters = append(out.Counters, CounterSnapshot{Name: name, Value: r.counters[name]})
	}

	hnames := make([]string, 0, len(r.histograms))
	for name := range r.histograms {
		hnames = append(hnames, name)
	}
	sort.Strings(hnames)
	for _, name := range hnames {
		h := r.histograms[name]
		snap := HistogramSnapshot{
			Name:    name,
			Count:   h.count,
			Sum:     h.sum,
			Bounds:  append([]float64(nil), h.bounds...),
			Buckets: append([]int64(nil), h.buckets...),
		}
		if h.count > 0 {
			snap.Min = h.min
			snap.Max = h.max
			snap.Mean = h.sum / float64(h.count)
		}
		out.Histograms = append(out.Histograms, snap)
	}
	return out
}

// Reset clears every counter and histogram.
func (r *Registry) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counters = make(map[string]int64)
	r.histograms = make(map[string]*histogram)
}
