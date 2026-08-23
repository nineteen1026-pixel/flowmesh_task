package event

import (
	"errors"
	"reflect"
	"testing"

	"flowmesh/internal/clock"
)

func TestPublishReachesSubscribers(t *testing.T) {
	bus := NewBus(clock.NewFake(), 4)
	defer bus.Close()

	a, err := bus.Subscribe("a")
	if err != nil {
		t.Fatalf("Subscribe error: %v", err)
	}
	b, err := bus.Subscribe("b")
	if err != nil {
		t.Fatalf("Subscribe error: %v", err)
	}
	if bus.Subscribers() != 2 {
		t.Fatalf("Subscribers() = %d", bus.Subscribers())
	}
	if delivered := bus.PublishKind(KindRunStarted, "run-1", "", "hello"); delivered != 2 {
		t.Fatalf("Publish delivered to %d subscribers, want 2", delivered)
	}
	for _, sub := range []*Subscription{a, b} {
		select {
		case ev := <-sub.C():
			if ev.Kind != KindRunStarted || ev.RunID != "run-1" || ev.Message != "hello" {
				t.Fatalf("event = %+v", ev)
			}
			if ev.Seq != 1 {
				t.Fatalf("Seq = %d, want 1", ev.Seq)
			}
			if ev.At.IsZero() {
				t.Fatalf("event was not stamped with a time")
			}
		default:
			t.Fatalf("subscriber %s received nothing", sub.Name())
		}
	}
	if bus.Sequence() != 1 {
		t.Fatalf("Sequence() = %d", bus.Sequence())
	}
	if !reflect.DeepEqual(bus.Names(), []string{"a", "b"}) {
		t.Fatalf("Names() = %v", bus.Names())
	}
}

func TestDropWhenBufferFull(t *testing.T) {
	bus := NewBus(clock.NewFake(), 1)
	defer bus.Close()
	sub, err := bus.SubscribeBuffered("slow", 1)
	if err != nil {
		t.Fatalf("SubscribeBuffered error: %v", err)
	}
	bus.PublishKind(KindTaskStarted, "run", "t1", "one")
	bus.PublishKind(KindTaskStarted, "run", "t2", "two")
	bus.PublishKind(KindTaskStarted, "run", "t3", "three")

	if got := bus.Dropped(); got != 2 {
		t.Fatalf("Dropped() = %d, want 2", got)
	}
	if got := bus.DroppedFor(sub); got != 2 {
		t.Fatalf("DroppedFor() = %d, want 2", got)
	}
	if got := bus.DroppedFor(nil); got != 0 {
		t.Fatalf("DroppedFor(nil) = %d", got)
	}
	ev := <-sub.C()
	if ev.TaskID != "t1" {
		t.Fatalf("kept event = %s, want the oldest", ev.TaskID)
	}
}

func TestSubscribeValidation(t *testing.T) {
	bus := NewBus(nil, 0)
	defer bus.Close()
	if _, err := bus.SubscribeBuffered("x", 0); !errors.Is(err, ErrBadBuffer) {
		t.Fatalf("buffer 0 error = %v", err)
	}
}

func TestUnsubscribe(t *testing.T) {
	bus := NewBus(clock.NewFake(), 2)
	defer bus.Close()
	sub, err := bus.Subscribe("one")
	if err != nil {
		t.Fatalf("Subscribe error: %v", err)
	}
	if !bus.Unsubscribe(sub) {
		t.Fatalf("Unsubscribe reported false")
	}
	if bus.Unsubscribe(sub) {
		t.Fatalf("double Unsubscribe reported true")
	}
	if bus.Unsubscribe(nil) {
		t.Fatalf("Unsubscribe(nil) reported true")
	}
	if _, open := <-sub.C(); open {
		t.Fatalf("channel stayed open after Unsubscribe")
	}
	if bus.Subscribers() != 0 {
		t.Fatalf("Subscribers() = %d", bus.Subscribers())
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	bus := NewBus(clock.NewFake(), 2)
	sub, err := bus.Subscribe("one")
	if err != nil {
		t.Fatalf("Subscribe error: %v", err)
	}
	bus.Close()
	bus.Close()
	if !bus.Closed() {
		t.Fatalf("Closed() = false")
	}
	if _, open := <-sub.C(); open {
		t.Fatalf("channel stayed open after Close")
	}
	if delivered := bus.PublishKind(KindRunFinished, "r", "", ""); delivered != 0 {
		t.Fatalf("Publish after Close delivered %d", delivered)
	}
	if _, err := bus.Subscribe("late"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Subscribe after Close error = %v", err)
	}
}

func TestEventFields(t *testing.T) {
	ev := Event{Fields: map[string]string{"b": "2", "a": "1"}}
	if !reflect.DeepEqual(ev.FieldNames(), []string{"a", "b"}) {
		t.Fatalf("FieldNames() = %v", ev.FieldNames())
	}
	if value, ok := ev.Field("a"); !ok || value != "1" {
		t.Fatalf("Field(a) = %q, %v", value, ok)
	}
	if _, ok := ev.Field("zz"); ok {
		t.Fatalf("Field(zz) reported true")
	}
	empty := Event{}
	if empty.FieldNames() != nil {
		t.Fatalf("FieldNames() on empty event = %v", empty.FieldNames())
	}
	if _, ok := empty.Field("a"); ok {
		t.Fatalf("Field on empty event reported true")
	}
}

func TestSubscriptionAccessors(t *testing.T) {
	bus := NewBus(clock.NewFake(), 2)
	defer bus.Close()
	sub, err := bus.Subscribe("watcher")
	if err != nil {
		t.Fatalf("Subscribe error: %v", err)
	}
	if sub.ID() == 0 || sub.Name() != "watcher" {
		t.Fatalf("subscription = %d %q", sub.ID(), sub.Name())
	}
}
