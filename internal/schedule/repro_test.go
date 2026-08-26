package schedule

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"flowmesh/internal/clock"
	"flowmesh/internal/limits"
	"flowmesh/internal/model"
	"flowmesh/internal/registry"
	"flowmesh/internal/retry"
	"flowmesh/internal/state"
)

// TestSchedulerFanOutBoundedByGlobalCapacity is the regression test for the
// bug where the scheduler's fan-out ignored the limiter's global capacity.
// With a limiter of global=2 and a wide per-type limit (which used to bypass
// the global check entirely), running 24 independent tasks must:
//   - never exceed peak concurrency of 2,
//   - never grow the rejected counter (the old tight TryAcquire retry loop
//     inflated it via high-frequency retries),
//   - leak no tokens.
func TestSchedulerFanOutBoundedByGlobalCapacity(t *testing.T) {
	reg := registry.New()
	var mu sync.Mutex
	current, peak := 0, 0
	_ = reg.RegisterFunc("work", func(ctx context.Context, task model.Task, attempt int) (registry.Result, error) {
		mu.Lock()
		current++
		if current > peak {
			peak = current
		}
		mu.Unlock()
		time.Sleep(2 * time.Millisecond)
		mu.Lock()
		current--
		mu.Unlock()
		return registry.Result{}, nil
	})

	limiter := limits.MustNew(2)
	limiter.SetKeyLimit("work", 100) // wide per-type limit; must not bypass global=2

	s, err := New(Options{
		Clock:       clock.System(),
		Registry:    reg,
		Limiter:     limiter,
		MaxParallel: 24, // deliberately larger than the global capacity
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	tasks := make([]model.Task, 24)
	for i := range tasks {
		tasks[i] = model.Task{Name: fmt.Sprintf("t%02d", i), Type: "work"}
	}
	wf := &model.Workflow{Name: "repro", Version: "1", MaxParallel: 24, Tasks: tasks}

	run, err := s.Run(context.Background(), wf, nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(run.Tasks) != 24 {
		t.Fatalf("run tasks = %d, want 24", len(run.Tasks))
	}

	rejected := limiter.Stats().Rejected
	if peak > 2 {
		t.Errorf("peak concurrency %d exceeded global capacity 2", peak)
	}
	if rejected > 0 {
		t.Errorf("rejected counter grew to %d via high-frequency TryAcquire retries", rejected)
	}
	if limiter.InUse() != 0 {
		t.Errorf("tokens leaked: %d still held", limiter.InUse())
	}
	t.Logf("peak=%d rejected=%d", peak, rejected)
}

// TestCriticalFailureWakesQueuedAcquireWaiters guards the stop propagation
// added for the blocking limiter.Acquire. With a per-type limit of 1, the
// second task in a batch queues inside Acquire. When the first (critical)
// task fails, setStopped must cancel the run context so the queued waiter
// unblocks and is abandoned rather than parking forever or spinning up the
// rejected counter.
func TestCriticalFailureWakesQueuedAcquireWaiters(t *testing.T) {
	reg := registry.New()
	gate := make(chan struct{})
	_ = reg.RegisterFunc("slow", func(ctx context.Context, task model.Task, attempt int) (registry.Result, error) {
		// The critical task fails on its only attempt; peers are queued
		// behind the per-type limit of 1 and never reach the handler.
		<-gate
		return registry.Result{}, errors.New("critical boom")
	})

	limiter := limits.MustNew(4)
	limiter.SetKeyLimit("slow", 1) // serialise: peers queue in Acquire

	s, err := New(Options{
		Clock:       clock.System(),
		Registry:    reg,
		Limiter:     limiter,
		MaxParallel: 4,
		Policy:      retry.Policy{MaxAttempts: 1},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	wf := &model.Workflow{
		Name:        "queue-stop",
		Version:     "1",
		MaxParallel: 4,
		Tasks: []model.Task{
			{Name: "lead", Type: "slow", Critical: true, MaxAttempts: 1},
			{Name: "peer", Type: "slow", MaxAttempts: 1},
		},
	}

	done := make(chan struct{})
	go func() {
		run, err := s.Run(context.Background(), wf, nil)
		if err != nil {
			t.Errorf("Run: %v", err)
		}
		if run.State != state.Failed {
			t.Errorf("run state = %s, want failed", run.State)
		}
		// The queued peer must not be left Running: it was abandoned.
		peer, _ := run.TaskRun("peer")
		if peer.State == state.Running {
			t.Errorf("peer left running after critical failure")
		}
		close(done)
	}()

	// Give the run time to start the lead task (holding the only token)
	// and park the peer in Acquire, then let the lead fail.
	time.Sleep(20 * time.Millisecond)
	close(gate)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("Run did not return; queued Acquire waiter never unblocked on stop")
	}
	if rejected := limiter.Stats().Rejected; rejected != 0 {
		t.Errorf("rejected = %d, want 0 (queued waiters must not be counted)", rejected)
	}
}
