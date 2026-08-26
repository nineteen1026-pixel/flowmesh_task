package metrics

import (
	"errors"
	"reflect"
	"testing"
)

func TestCounters(t *testing.T) {
	r := New()
	if err := r.Inc("tasks"); err != nil {
		t.Fatalf("Inc error: %v", err)
	}
	if err := r.Add("tasks", 4); err != nil {
		t.Fatalf("Add error: %v", err)
	}
	if err := r.Add("other", -2); err != nil {
		t.Fatalf("Add error: %v", err)
	}
	if value, ok := r.CounterValue("tasks"); !ok || value != 5 {
		t.Fatalf("CounterValue(tasks) = %d, %v", value, ok)
	}
	if value, ok := r.CounterValue("other"); !ok || value != -2 {
		t.Fatalf("CounterValue(other) = %d, %v", value, ok)
	}
	if _, ok := r.CounterValue("missing"); ok {
		t.Fatalf("CounterValue(missing) reported true")
	}
	if !reflect.DeepEqual(r.CounterNames(), []string{"other", "tasks"}) {
		t.Fatalf("CounterNames() = %v", r.CounterNames())
	}
}

func TestEmptyNameRejected(t *testing.T) {
	r := New()
	if err := r.Add("", 1); !errors.Is(err, ErrEmptyName) {
		t.Errorf("Add(\"\") error = %v", err)
	}
	if err := r.Observe("", 1); !errors.Is(err, ErrEmptyName) {
		t.Errorf("Observe(\"\") error = %v", err)
	}
	if err := r.NewHistogram("", []float64{1}); !errors.Is(err, ErrEmptyName) {
		t.Errorf("NewHistogram(\"\") error = %v", err)
	}
	if err := r.NewHistogram("h", nil); !errors.Is(err, ErrNoBuckets) {
		t.Errorf("NewHistogram(no bounds) error = %v", err)
	}
}

func TestHistogramBuckets(t *testing.T) {
	r := New()
	if err := r.NewHistogram("latency", []float64{20, 10, 10, 5}); err != nil {
		t.Fatalf("NewHistogram error: %v", err)
	}
	for _, value := range []float64{1, 5, 7, 10, 15, 20, 100} {
		if err := r.Observe("latency", value); err != nil {
			t.Fatalf("Observe error: %v", err)
		}
	}
	snap, ok := r.Snapshot().Histogram("latency")
	if !ok {
		t.Fatalf("histogram missing from the snapshot")
	}
	if !reflect.DeepEqual(snap.Bounds, []float64{5, 10, 20}) {
		t.Fatalf("Bounds = %v, want sorted and deduplicated", snap.Bounds)
	}
	if !reflect.DeepEqual(snap.Buckets, []int64{2, 2, 2, 1}) {
		t.Fatalf("Buckets = %v", snap.Buckets)
	}
	if snap.Count != 7 {
		t.Fatalf("Count = %d", snap.Count)
	}
	if snap.Min != 1 || snap.Max != 100 {
		t.Fatalf("Min/Max = %v/%v", snap.Min, snap.Max)
	}
	if snap.Sum != 158 {
		t.Fatalf("Sum = %v", snap.Sum)
	}
	if snap.Mean < 22.5 || snap.Mean > 22.6 {
		t.Fatalf("Mean = %v", snap.Mean)
	}
}

func TestNewHistogramKeepsFirstDefinition(t *testing.T) {
	r := New()
	if err := r.NewHistogram("h", []float64{1, 2}); err != nil {
		t.Fatalf("NewHistogram error: %v", err)
	}
	if err := r.NewHistogram("h", []float64{100}); err != nil {
		t.Fatalf("re-registering error: %v", err)
	}
	snap, _ := r.Snapshot().Histogram("h")
	if !reflect.DeepEqual(snap.Bounds, []float64{1, 2}) {
		t.Fatalf("Bounds = %v, want the original definition", snap.Bounds)
	}
}

func TestObserveCreatesDefaultHistogram(t *testing.T) {
	r := New()
	if err := r.Observe("implicit", 3); err != nil {
		t.Fatalf("Observe error: %v", err)
	}
	snap, ok := r.Snapshot().Histogram("implicit")
	if !ok {
		t.Fatalf("implicit histogram was not created")
	}
	if !reflect.DeepEqual(snap.Bounds, DefaultBounds()) {
		t.Fatalf("Bounds = %v", snap.Bounds)
	}
	if !reflect.DeepEqual(r.HistogramNames(), []string{"implicit"}) {
		t.Fatalf("HistogramNames() = %v", r.HistogramNames())
	}
}

func TestSnapshotIsSortedAndDetached(t *testing.T) {
	r := New()
	_ = r.Inc("b")
	_ = r.Inc("a")
	_ = r.Observe("z", 1)
	_ = r.Observe("y", 1)

	snap := r.Snapshot()
	if len(snap.Counters) != 2 || snap.Counters[0].Name != "a" {
		t.Fatalf("Counters = %v", snap.Counters)
	}
	if len(snap.Histograms) != 2 || snap.Histograms[0].Name != "y" {
		t.Fatalf("Histograms = %v", snap.Histograms)
	}
	snap.Counters[0].Value = 99
	if value, _ := r.CounterValue("a"); value != 1 {
		t.Fatalf("snapshot mutation leaked back into the registry")
	}
	if _, ok := snap.Counter("a"); !ok {
		t.Fatalf("Counter lookup failed")
	}
	if _, ok := snap.Counter("nope"); ok {
		t.Fatalf("Counter lookup found a missing metric")
	}
	if _, ok := snap.Histogram("nope"); ok {
		t.Fatalf("Histogram lookup found a missing metric")
	}
}

func TestReset(t *testing.T) {
	r := New()
	_ = r.Inc("a")
	_ = r.Observe("h", 1)
	r.Reset()
	if len(r.CounterNames()) != 0 || len(r.HistogramNames()) != 0 {
		t.Fatalf("Reset did not clear the registry")
	}
}

func TestEmptyHistogramSnapshot(t *testing.T) {
	r := New()
	if err := r.NewHistogram("h", []float64{1}); err != nil {
		t.Fatalf("NewHistogram error: %v", err)
	}
	snap, _ := r.Snapshot().Histogram("h")
	if snap.Count != 0 || snap.Min != 0 || snap.Max != 0 || snap.Mean != 0 {
		t.Fatalf("empty histogram snapshot = %+v", snap)
	}
}
