package limits

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"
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

// TestGlobalBudgetAlwaysEnforcedWithPerKeyLimit is the regression test for
// the bug where a configured per key limit bypassed the global budget:
// TryAcquire used an else branch, so once a key had its own limit the
// global ceiling was never checked. A wide per key limit must not punch
// through the (smaller) global budget.
func TestGlobalBudgetAlwaysEnforcedWithPerKeyLimit(t *testing.T) {
	l := MustNew(2)
	l.SetKeyLimit("work", 100) // far wider than the global budget

	// The first two acquire the global budget.
	if err := l.TryAcquire("work"); err != nil {
		t.Fatalf("1st acquire error: %v", err)
	}
	if err := l.TryAcquire("work"); err != nil {
		t.Fatalf("2nd acquire error: %v", err)
	}
	// The third must be rejected by the global budget even though the
	// per key limit (100) has plenty of room.
	var busy *BusyError
	if err := l.TryAcquire("work"); !errors.As(err, &busy) {
		t.Fatalf("3rd acquire error = %v, want BusyError", err)
	}
	if busy.Capacity != 2 {
		t.Fatalf("BusyError.Capacity = %d, want the global 2", busy.Capacity)
	}
	if l.InUse() != 2 || l.Available() != 0 {
		t.Fatalf("inUse/available = %d/%d, want 2/0", l.InUse(), l.Available())
	}
	// Releasing one token lets the next acquire through.
	if err := l.Release("work"); err != nil {
		t.Fatalf("Release error: %v", err)
	}
	if err := l.TryAcquire("work"); err != nil {
		t.Fatalf("acquire after release error: %v", err)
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

// TestAcquireBlocksThenProceedsOnRelease checks that the queueing
// Acquire waits for a token to free up and then succeeds.
func TestAcquireBlocksThenProceedsOnRelease(t *testing.T) {
	l := MustNew(1)
	if err := l.TryAcquire("work"); err != nil {
		t.Fatalf("seed acquire: %v", err)
	}

	got := make(chan error, 1)
	go func() { got <- l.Acquire(context.Background(), "work") }()
	// Give the waiter time to park on the cond before releasing.
	time.Sleep(5 * time.Millisecond)
	if err := l.Release("work"); err != nil {
		t.Fatalf("Release: %v", err)
	}
	select {
	case err := <-got:
		if err != nil {
			t.Fatalf("Acquire returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatalf("Acquire did not proceed after Release")
	}
	if l.InUse() != 1 {
		t.Fatalf("InUse = %d after acquire", l.InUse())
	}
}

// TestAcquireNeverReportsRejectedForQueuedWaiter is the guarantee the
// scheduler relies on: a caller that merely waits for a token must not
// inflate the rejected counter (the old tight TryAcquire retry loop did).
func TestAcquireNeverReportsRejectedForQueuedWaiter(t *testing.T) {
	l := MustNew(1)
	if err := l.TryAcquire("work"); err != nil {
		t.Fatalf("seed acquire: %v", err)
	}

	done := make(chan struct{})
	go func() {
		_ = l.Acquire(context.Background(), "work")
		close(done)
	}()
	// Let the waiter park, then release so it proceeds promptly.
	time.Sleep(5 * time.Millisecond)
	if err := l.Release("work"); err != nil {
		t.Fatalf("Release: %v", err)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("Acquire did not return after Release")
	}
	if rejected := l.Stats().Rejected; rejected != 0 {
		t.Fatalf("Rejected = %d, want 0 (queued waiters must not be counted)", rejected)
	}
}

// TestAcquireReturnsOnContextCancellation ensures a cancelled Acquire
// returns promptly and does not leak a held token.
func TestAcquireReturnsOnContextCancellation(t *testing.T) {
	l := MustNew(1)
	if err := l.TryAcquire("work"); err != nil {
		t.Fatalf("seed acquire: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	got := make(chan error, 1)
	go func() { got <- l.Acquire(ctx, "work") }()
	time.Sleep(5 * time.Millisecond)
	cancel()
	select {
	case err := <-got:
		if err == nil {
			t.Fatalf("Acquire succeeded after context cancel")
		}
	case <-time.After(time.Second):
		t.Fatalf("Acquire did not return after context cancel")
	}
	// No token should have been handed out to the cancelled waiter.
	if l.InUse() != 1 {
		t.Fatalf("InUse = %d after cancelled acquire, want 1", l.InUse())
	}
}
