package logbuf

import (
	"errors"
	"testing"
	"time"

	"flowmesh/internal/clock"
)

func newRing(t *testing.T, capacity int) (*Ring, *clock.Fake) {
	t.Helper()
	fake := clock.NewFake()
	ring, err := New(fake, capacity)
	if err != nil {
		t.Fatalf("New error: %v", err)
	}
	return ring, fake
}

func TestNewValidation(t *testing.T) {
	if _, err := New(nil, 0); !errors.Is(err, ErrBadCapacity) {
		t.Fatalf("New(0) error = %v", err)
	}
	if r, err := New(nil, 4); err != nil || r.Capacity() != 4 {
		t.Fatalf("New(4) = %v, %v", r, err)
	}
}

func TestAppendStampsEntries(t *testing.T) {
	ring, fake := newRing(t, 4)
	first := ring.Infof("run-1", "task-a", "hello")
	if first.Seq != 1 || first.Level != LevelInfo {
		t.Fatalf("entry = %+v", first)
	}
	if !first.At.Equal(clock.Epoch) {
		t.Fatalf("At = %s, want %s", first.At, clock.Epoch)
	}
	fake.Advance(time.Second)
	second := ring.Errorf("run-1", "task-a", "boom")
	if second.Seq != 2 || second.Level != LevelError {
		t.Fatalf("entry = %+v", second)
	}
	if !second.At.After(first.At) {
		t.Fatalf("second entry is not newer")
	}
	if ring.Len() != 2 {
		t.Fatalf("Len() = %d", ring.Len())
	}
}

func TestEvictionKeepsNewest(t *testing.T) {
	ring, _ := newRing(t, 3)
	for _, msg := range []string{"one", "two", "three", "four", "five"} {
		ring.Infof("run", "", msg)
	}
	all := ring.All()
	if len(all) != 3 {
		t.Fatalf("All() returned %d entries, want 3", len(all))
	}
	if all[0].Message != "three" || all[2].Message != "five" {
		t.Fatalf("ring kept %v", []string{all[0].Message, all[1].Message, all[2].Message})
	}
	if ring.Evicted() != 2 {
		t.Fatalf("Evicted() = %d, want 2", ring.Evicted())
	}
}

func TestTail(t *testing.T) {
	ring, _ := newRing(t, 8)
	for i := 0; i < 5; i++ {
		ring.Infof("run", "", string(rune('a'+i)))
	}
	tail := ring.Tail(2)
	if len(tail) != 2 || tail[1].Message != "e" {
		t.Fatalf("Tail(2) = %v", tail)
	}
	if got := ring.Tail(50); len(got) != 5 {
		t.Fatalf("Tail(50) returned %d entries", len(got))
	}
	if got := ring.Tail(0); got != nil {
		t.Fatalf("Tail(0) = %v", got)
	}
}

func TestFilters(t *testing.T) {
	ring, _ := newRing(t, 16)
	ring.Append(LevelDebug, "run-1", "a", "debug line")
	ring.Append(LevelInfo, "run-1", "b", "info line")
	ring.Append(LevelWarn, "run-2", "c", "warn line")
	ring.Append(LevelError, "run-2", "c", "error line")

	if got := ring.ByRun("run-1"); len(got) != 2 {
		t.Fatalf("ByRun(run-1) returned %d entries", len(got))
	}
	if got := ring.Query(Filter{TaskID: "c"}); len(got) != 2 {
		t.Fatalf("TaskID filter returned %d entries", len(got))
	}
	if got := ring.Query(Filter{MinLevel: LevelWarn}); len(got) != 2 {
		t.Fatalf("MinLevel filter returned %d entries", len(got))
	}
	if got := ring.Query(Filter{Contains: "error"}); len(got) != 1 {
		t.Fatalf("Contains filter returned %d entries", len(got))
	}
	if got := ring.Query(Filter{SinceSeq: 2}); len(got) != 2 {
		t.Fatalf("SinceSeq filter returned %d entries", len(got))
	}
	if got := ring.Query(Filter{RunID: "nope"}); len(got) != 0 {
		t.Fatalf("unknown run filter returned %d entries", len(got))
	}
}

func TestLevelHelpers(t *testing.T) {
	if !AtLeast(LevelError, LevelWarn) {
		t.Errorf("error should be at least warn")
	}
	if AtLeast(LevelDebug, LevelInfo) {
		t.Errorf("debug should not reach info")
	}
	if AtLeast(Level("bogus"), LevelInfo) {
		t.Errorf("unknown level should not match")
	}
	if !ValidLevel(LevelWarn) || ValidLevel(Level("bogus")) {
		t.Errorf("ValidLevel is wrong")
	}
	if len(Levels()) != 4 {
		t.Errorf("Levels() = %v", Levels())
	}
}

func TestReset(t *testing.T) {
	ring, _ := newRing(t, 4)
	ring.Infof("run", "", "one")
	ring.Reset()
	if ring.Len() != 0 || len(ring.All()) != 0 {
		t.Fatalf("Reset did not empty the ring")
	}
	entry := ring.Infof("run", "", "two")
	if entry.Seq != 2 {
		t.Fatalf("Reset should keep the sequence counter, got %d", entry.Seq)
	}
}

func TestMustNewPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatalf("MustNew did not panic on an invalid capacity")
		}
	}()
	MustNew(nil, 0)
}
