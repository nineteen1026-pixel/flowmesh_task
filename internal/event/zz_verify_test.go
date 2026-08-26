package event

import (
	"sync"
	"testing"

	"flowmesh/internal/clock"
	"flowmesh/internal/metrics"
)

// TestVerifyExportedCountersMatchTheBus checks that the counters the bus
// mirrors into a metric registry keep matching the bus totals, also while
// events are being published from other goroutines.
func TestVerifyExportedCountersMatchTheBus(t *testing.T) {
	reg := metrics.New()
	bus := NewBus(clock.NewFake(), 4)
	if _, err := bus.Subscribe("watcher"); err != nil {
		t.Fatalf("Subscribe error: %v", err)
	}
	for i := 0; i < 6; i++ {
		bus.PublishKind(KindRunStarted, "r1", "", "started")
	}
	for i := 0; i < 3; i++ {
		if err := bus.ExportTo(reg); err != nil {
			t.Fatalf("ExportTo error: %v", err)
		}
	}
	published, ok := reg.CounterValue(MetricEventsPublished)
	if !ok || published != int64(bus.Sequence()) {
		t.Fatalf("%s = %d (present %v) after 3 exports, want %d",
			MetricEventsPublished, published, ok, bus.Sequence())
	}
	dropped, ok := reg.CounterValue(MetricEventsDropped)
	if !ok || dropped != int64(bus.Dropped()) {
		t.Fatalf("%s = %d (present %v) after 3 exports, want %d",
			MetricEventsDropped, dropped, ok, bus.Dropped())
	}

	busy := NewBus(clock.NewFake(), 8)
	if _, err := busy.Subscribe("slow"); err != nil {
		t.Fatalf("Subscribe error: %v", err)
	}
	live := metrics.New()
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 250; j++ {
				busy.PublishKind(KindTaskStarted, "r2", "t", "tick")
			}
		}()
	}
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 250; j++ {
				if err := busy.ExportTo(live); err != nil {
					return
				}
			}
		}()
	}
	wg.Wait()
	if err := busy.ExportTo(live); err != nil {
		t.Fatalf("final ExportTo error: %v", err)
	}
	got, _ := live.CounterValue(MetricEventsPublished)
	if got != int64(busy.Sequence()) {
		t.Fatalf("%s = %d after concurrent publishing, want %d",
			MetricEventsPublished, got, busy.Sequence())
	}
	gotDropped, _ := live.CounterValue(MetricEventsDropped)
	if gotDropped != int64(busy.Dropped()) {
		t.Fatalf("%s = %d after concurrent publishing, want %d",
			MetricEventsDropped, gotDropped, busy.Dropped())
	}
}
