package limits_test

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
	"flowmesh/internal/schedule"
	"flowmesh/internal/state"
)

// TestVerifyGlobalBudgetHoldsWithPerKeyLimits checks that the global token
// budget stays in force for keys that also carry their own budget, both on
// the limiter itself and on the fan-out the scheduler derives from it.
func TestVerifyGlobalBudgetHoldsWithPerKeyLimits(t *testing.T) {
	l := limits.MustNew(2)
	l.SetKeyLimit("work", 16)
	if err := l.TryAcquire("work"); err != nil {
		t.Fatalf("first acquire error: %v", err)
	}
	if err := l.TryAcquire("work"); err != nil {
		t.Fatalf("second acquire error: %v", err)
	}
	err := l.TryAcquire("work")
	var busy *limits.BusyError
	if !errors.As(err, &busy) {
		t.Fatalf("third acquire error = %v, want *limits.BusyError (global %d, in use %d)",
			err, l.Global(), l.InUse())
	}

	limiter := limits.MustNew(2)
	limiter.SetKeyLimit("work", 16)

	var mu sync.Mutex
	current, peak := 0, 0
	reg := registry.New()
	if err := reg.RegisterFunc("work", func(ctx context.Context, task model.Task, attempt int) (registry.Result, error) {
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
	}); err != nil {
		t.Fatalf("RegisterFunc error: %v", err)
	}

	s, err := schedule.New(schedule.Options{
		Clock:       clock.System(),
		Registry:    reg,
		Limiter:     limiter,
		MaxParallel: 32,
	})
	if err != nil {
		t.Fatalf("schedule.New error: %v", err)
	}

	wf := &model.Workflow{Name: "fan-out", Version: "1", MaxParallel: 32}
	for i := 0; i < 24; i++ {
		wf.Tasks = append(wf.Tasks, model.Task{Name: fmt.Sprintf("t%02d", i), Type: "work"})
	}

	run, err := s.Run(context.Background(), wf, nil)
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if run.State != state.Succeeded {
		t.Fatalf("run state = %s, want succeeded", run.State)
	}

	mu.Lock()
	observed := peak
	mu.Unlock()
	if observed > limiter.Global() {
		t.Fatalf("peak concurrency = %d, the global budget is %d", observed, limiter.Global())
	}
	if stats := limiter.Stats(); stats.Rejected != 0 {
		t.Fatalf("the scheduler was turned away %d times by a budget of %d (acquired %d)",
			stats.Rejected, limiter.Global(), stats.Acquired)
	}
	if limiter.InUse() != 0 {
		t.Fatalf("InUse() = %d after the run", limiter.InUse())
	}
}
