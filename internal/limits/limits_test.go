package limits

import (
	"errors"
	"reflect"
	"sync"
	"testing"
)

func TestNewValidation(t *testing.T) {
	if _, err := New(0); !errors.Is(err, ErrBadCapacity) {
		t.Fatalf("New(0) error = %v", err)
	}
	l, err := New(2)
	if err != nil {
		t.Fatalf("New(2) error: %v", err)
	}
	if l.Global() != 2 || l.Available() != 2 || l.InUse() != 0 {
		t.Fatalf("fresh limiter = %d/%d/%d", l.Global(), l.Available(), l.InUse())
	}
}

func TestGlobalBudget(t *testing.T) {
	l := MustNew(2)
	if err := l.TryAcquire("a"); err != nil {
		t.Fatalf("first acquire error: %v", err)
	}
	if err := l.TryAcquire("b"); err != nil {
		t.Fatalf("second acquire error: %v", err)
	}
	err := l.TryAcquire("c")
	var busy *BusyError
	if !errors.As(err, &busy) {
		t.Fatalf("third acquire error = %v, want BusyError", err)
	}
	if busy.Capacity != 2 {
		t.Fatalf("BusyError.Capacity = %d", busy.Capacity)
	}
	if l.Available() != 0 {
		t.Fatalf("Available() = %d", l.Available())
	}
	if err := l.Release("a"); err != nil {
		t.Fatalf("Release error: %v", err)
	}
	if err := l.TryAcquire("c"); err != nil {
		t.Fatalf("acquire after release error: %v", err)
	}
}

func TestPerKeyBudget(t *testing.T) {
	l := MustNew(8)
	l.SetKeyLimit("load", 1)
	if capacity, ok := l.KeyLimit("load"); !ok || capacity != 1 {
		t.Fatalf("KeyLimit(load) = %d, %v", capacity, ok)
	}
	if err := l.TryAcquire("load"); err != nil {
		t.Fatalf("first load acquire error: %v", err)
	}
	if err := l.TryAcquire("load"); err == nil {
		t.Fatalf("per key limit was not enforced")
	}
	if err := l.TryAcquire("extract"); err != nil {
		t.Fatalf("other key should still be free: %v", err)
	}
	if l.InUseFor("load") != 1 {
		t.Fatalf("InUseFor(load) = %d", l.InUseFor("load"))
	}
	if !reflect.DeepEqual(l.Keys(), []string{"extract", "load"}) {
		t.Fatalf("Keys() = %v", l.Keys())
	}
	l.SetKeyLimit("load", 0)
	if _, ok := l.KeyLimit("load"); ok {
		t.Fatalf("SetKeyLimit(0) did not clear the limit")
	}
	if err := l.TryAcquire("load"); err != nil {
		t.Fatalf("acquire after clearing the limit: %v", err)
	}
}

func TestReleaseValidation(t *testing.T) {
	l := MustNew(2)
	if err := l.Release("nothing"); !errors.Is(err, ErrNotHeld) {
		t.Fatalf("Release without acquire error = %v", err)
	}
	if err := l.TryAcquire("a"); err != nil {
		t.Fatalf("acquire error: %v", err)
	}
	if err := l.Release("a"); err != nil {
		t.Fatalf("Release error: %v", err)
	}
	if err := l.Release("a"); !errors.Is(err, ErrNotHeld) {
		t.Fatalf("double release error = %v", err)
	}
	if l.InUse() != 0 {
		t.Fatalf("InUse() = %d after balanced release", l.InUse())
	}
	if len(l.Keys()) != 0 {
		t.Fatalf("Keys() = %v, want empty", l.Keys())
	}
}

func TestStats(t *testing.T) {
	l := MustNew(1)
	l.SetKeyLimit("load", 1)
	_ = l.TryAcquire("load")
	_ = l.TryAcquire("load")

	stats := l.Stats()
	if stats.Global != 1 || stats.InUse != 1 {
		t.Fatalf("stats = %+v", stats)
	}
	if stats.Acquired != 1 || stats.Rejected != 1 {
		t.Fatalf("stats counters = %+v", stats)
	}
	if stats.PerKey["load"] != 1 || stats.KeyLimits["load"] != 1 {
		t.Fatalf("stats maps = %+v", stats)
	}
	stats.PerKey["load"] = 99
	if l.InUseFor("load") != 1 {
		t.Fatalf("Stats leaked internal state")
	}
}

func TestResize(t *testing.T) {
	l := MustNew(1)
	if err := l.Resize(0); !errors.Is(err, ErrBadCapacity) {
		t.Fatalf("Resize(0) error = %v", err)
	}
	if err := l.Resize(3); err != nil {
		t.Fatalf("Resize error: %v", err)
	}
	if l.Global() != 3 {
		t.Fatalf("Global() = %d", l.Global())
	}
}

func TestConcurrentAcquireNeverExceedsBudget(t *testing.T) {
	const capacity = 4
	l := MustNew(capacity)

	var wg sync.WaitGroup
	var mu sync.Mutex
	peak := 0
	current := 0

	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := l.TryAcquire("work"); err != nil {
				return
			}
			mu.Lock()
			current++
			if current > peak {
				peak = current
			}
			mu.Unlock()

			mu.Lock()
			current--
			mu.Unlock()
			_ = l.Release("work")
		}()
	}
	wg.Wait()

	if peak > capacity {
		t.Fatalf("peak concurrency %d exceeded the budget %d", peak, capacity)
	}
	if l.InUse() != 0 {
		t.Fatalf("InUse() = %d after all releases", l.InUse())
	}
}

func TestMustNewPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatalf("MustNew did not panic on an invalid capacity")
		}
	}()
	MustNew(-1)
}
