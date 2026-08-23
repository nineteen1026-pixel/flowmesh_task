// Package event implements the in-process broadcast bus used to notify
// observers about run and task lifecycle changes. Delivery is
// non-blocking: a subscriber that cannot keep up loses events and the
// bus counts the drops.
package event

import (
	"errors"
	"sort"
	"sync"
	"time"

	"flowmesh/internal/clock"
	"flowmesh/internal/metrics"
)

// The metric names the bus mirrors into a metric registry.
const (
	MetricEventsPublished = "events_published"
	MetricEventsDropped   = "events_dropped"
)

// Kind classifies an event.
type Kind string

// The event kinds emitted by the scheduler.
const (
	KindRunStarted    Kind = "run.started"
	KindRunFinished   Kind = "run.finished"
	KindTaskReady     Kind = "task.ready"
	KindTaskStarted   Kind = "task.started"
	KindTaskSucceeded Kind = "task.succeeded"
	KindTaskFailed    Kind = "task.failed"
	KindTaskSkipped   Kind = "task.skipped"
	KindTaskRetrying  Kind = "task.retrying"
	KindTaskCancelled Kind = "task.cancelled"
	KindBatchStarted  Kind = "batch.started"
	KindBatchFinished Kind = "batch.finished"
)

// Event is a single notification broadcast on the bus.
type Event struct {
	Seq     uint64            `json:"seq"`
	Kind    Kind              `json:"kind"`
	RunID   string            `json:"run_id,omitempty"`
	TaskID  string            `json:"task_id,omitempty"`
	Message string            `json:"message,omitempty"`
	At      time.Time         `json:"at"`
	Fields  map[string]string `json:"fields,omitempty"`
}

// Field reads an event field.
func (e Event) Field(key string) (string, bool) {
	if e.Fields == nil {
		return "", false
	}
	value, ok := e.Fields[key]
	return value, ok
}

// FieldNames lists the event field keys in sorted order.
func (e Event) FieldNames() []string {
	if len(e.Fields) == 0 {
		return nil
	}
	out := make([]string, 0, len(e.Fields))
	for key := range e.Fields {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

// ErrClosed is returned when the bus is used after Close.
var ErrClosed = errors.New("event: bus is closed")

// ErrBadBuffer is returned when a subscription requests a non positive
// buffer size.
var ErrBadBuffer = errors.New("event: buffer size must be > 0")

// Subscription is a single consumer registration.
type Subscription struct {
	id      uint64
	name    string
	ch      chan Event
	dropped uint64
}

// ID reports the bus assigned subscription identifier.
func (s *Subscription) ID() uint64 { return s.id }

// Name reports the subscriber name.
func (s *Subscription) Name() string { return s.name }

// C returns the channel events are delivered on.
func (s *Subscription) C() <-chan Event { return s.ch }

// Bus fans events out to every live subscription.
type Bus struct {
	mu       sync.Mutex
	clock    clock.Clock
	subs     map[uint64]*Subscription
	nextID   uint64
	seq      uint64
	dropped  uint64
	closed   bool
	capacity int
}

// NewBus builds a bus whose subscriptions default to the given buffer
// capacity. A non positive capacity falls back to 16.
func NewBus(c clock.Clock, capacity int) *Bus {
	if c == nil {
		c = clock.System()
	}
	if capacity <= 0 {
		capacity = 16
	}
	return &Bus{clock: c, subs: make(map[uint64]*Subscription), capacity: capacity}
}

// Subscribe registers a consumer using the bus default capacity.
func (b *Bus) Subscribe(name string) (*Subscription, error) {
	return b.SubscribeBuffered(name, b.capacity)
}

// SubscribeBuffered registers a consumer with an explicit buffer size.
func (b *Bus) SubscribeBuffered(name string, buffer int) (*Subscription, error) {
	if buffer <= 0 {
		return nil, ErrBadBuffer
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrClosed
	}
	b.nextID++
	sub := &Subscription{id: b.nextID, name: name, ch: make(chan Event, buffer)}
	b.subs[sub.id] = sub
	return sub, nil
}

// Unsubscribe removes a subscription and closes its channel. It reports
// whether the subscription was still registered.
func (b *Bus) Unsubscribe(sub *Subscription) bool {
	if sub == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	existing, ok := b.subs[sub.id]
	if !ok || existing != sub {
		return false
	}
	delete(b.subs, sub.id)
	close(sub.ch)
	return true
}

// Publish broadcasts an event to every subscription, stamping it with
// the bus sequence number and the current time when unset. It reports
// how many subscriptions received the event.
func (b *Bus) Publish(e Event) int {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return 0
	}
	b.seq++
	e.Seq = b.seq
	if e.At.IsZero() {
		e.At = b.clock.Now()
	}
	delivered := 0
	for _, sub := range b.subs {
		select {
		case sub.ch <- e:
			delivered++
		default:
			sub.dropped++
			b.dropped++
		}
	}
	b.mu.Unlock()
	return delivered
}

// PublishKind is a shorthand for publishing a simple event.
func (b *Bus) PublishKind(kind Kind, runID, taskID, message string) int {
	return b.Publish(Event{Kind: kind, RunID: runID, TaskID: taskID, Message: message})
}

// Dropped reports the total number of undelivered events.
func (b *Bus) Dropped() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.dropped
}

// DroppedFor reports the number of events a single subscription missed.
func (b *Bus) DroppedFor(sub *Subscription) uint64 {
	if sub == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return sub.dropped
}

// ExportTo mirrors the bus counters into a metric registry so that event
// throughput is reported next to the scheduler metrics. Repeated calls
// overwrite the previous values.
func (b *Bus) ExportTo(reg *metrics.Registry) error {
	if reg == nil {
		return nil
	}
	b.mu.Lock()
	published := int64(b.seq)
	dropped := int64(b.dropped)
	b.mu.Unlock()
	if err := reg.Set(MetricEventsPublished, published); err != nil {
		return err
	}
	return reg.Set(MetricEventsDropped, dropped)
}

// Subscribers reports the number of live subscriptions.
func (b *Bus) Subscribers() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.subs)
}

// Sequence reports how many events have been published.
func (b *Bus) Sequence() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.seq
}

// Names lists the subscriber names in sorted order.
func (b *Bus) Names() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]string, 0, len(b.subs))
	for _, sub := range b.subs {
		out = append(out, sub.name)
	}
	sort.Strings(out)
	return out
}

// Close shuts the bus down and closes every subscription channel.
func (b *Bus) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.closed = true
	for id, sub := range b.subs {
		close(sub.ch)
		delete(b.subs, id)
	}
}

// Closed reports whether the bus has been shut down.
func (b *Bus) Closed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closed
}
