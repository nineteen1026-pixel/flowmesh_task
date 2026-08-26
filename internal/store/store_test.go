package store

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"flowmesh/internal/model"
	"flowmesh/internal/state"
)

func newRun(id string, s state.State) *model.Run {
	return &model.Run{
		ID:        id,
		Workflow:  "ingest",
		State:     s,
		CreatedAt: time.Unix(1700000000, 0).UTC(),
		Tasks:     []model.TaskRun{{Name: "a", State: s}},
	}
}

func TestNewValidation(t *testing.T) {
	if _, err := NewMemory(0); !errors.Is(err, ErrBadCapacity) {
		t.Fatalf("NewMemory(0) error = %v", err)
	}
	m := MustNewMemory(3)
	if m.Capacity() != 3 || m.Len() != 0 {
		t.Fatalf("fresh store = %d/%d", m.Capacity(), m.Len())
	}
}

func TestSaveValidation(t *testing.T) {
	m := MustNewMemory(2)
	if err := m.Save(nil); !errors.Is(err, ErrNilRun) {
		t.Fatalf("Save(nil) error = %v", err)
	}
	if err := m.Save(&model.Run{}); !errors.Is(err, ErrEmptyID) {
		t.Fatalf("Save(no id) error = %v", err)
	}
}

func TestSaveAndGetStoresCopies(t *testing.T) {
	m := MustNewMemory(2)
	run := newRun("r1", state.Succeeded)
	if err := m.Save(run); err != nil {
		t.Fatalf("Save error: %v", err)
	}
	run.State = state.Failed

	stored, err := m.Get("r1")
	if err != nil {
		t.Fatalf("Get error: %v", err)
	}
	if stored.State != state.Succeeded {
		t.Fatalf("store kept a reference to the caller's run")
	}
	stored.Workflow = "mutated"
	again, _ := m.Get("r1")
	if again.Workflow != "ingest" {
		t.Fatalf("Get returned a live reference")
	}
	if !m.Has("r1") || m.Has("nope") {
		t.Fatalf("Has is wrong")
	}
	if m.Saves() != 1 {
		t.Fatalf("Saves() = %d", m.Saves())
	}
}

func TestGetMissing(t *testing.T) {
	m := MustNewMemory(2)
	_, err := m.Get("nope")
	var notFound *NotFoundError
	if !errors.As(err, &notFound) || notFound.ID != "nope" {
		t.Fatalf("Get(nope) error = %v", err)
	}
}

func TestListIsNewestFirst(t *testing.T) {
	m := MustNewMemory(5)
	for _, id := range []string{"r1", "r2", "r3"} {
		if err := m.Save(newRun(id, state.Succeeded)); err != nil {
			t.Fatalf("Save error: %v", err)
		}
	}
	if !reflect.DeepEqual(m.IDs(), []string{"r3", "r2", "r1"}) {
		t.Fatalf("IDs() = %v", m.IDs())
	}
	list := m.List()
	if len(list) != 3 || list[0].ID != "r3" {
		t.Fatalf("List() = %v", list)
	}
}

func TestUpdateKeepsPosition(t *testing.T) {
	m := MustNewMemory(5)
	_ = m.Save(newRun("r1", state.Running))
	_ = m.Save(newRun("r2", state.Running))
	updated := newRun("r1", state.Succeeded)
	if err := m.Save(updated); err != nil {
		t.Fatalf("Save error: %v", err)
	}
	if !reflect.DeepEqual(m.IDs(), []string{"r2", "r1"}) {
		t.Fatalf("update changed the ordering: %v", m.IDs())
	}
	if m.Len() != 2 {
		t.Fatalf("Len() = %d", m.Len())
	}
	got, _ := m.Get("r1")
	if got.State != state.Succeeded {
		t.Fatalf("update was not applied")
	}
}

func TestEvictionDropsOldest(t *testing.T) {
	m := MustNewMemory(2)
	_ = m.Save(newRun("r1", state.Succeeded))
	_ = m.Save(newRun("r2", state.Succeeded))
	_ = m.Save(newRun("r3", state.Succeeded))

	if m.Len() != 2 {
		t.Fatalf("Len() = %d, want 2", m.Len())
	}
	if m.Has("r1") {
		t.Fatalf("the oldest run was not evicted")
	}
	if m.Evicted() != 1 {
		t.Fatalf("Evicted() = %d", m.Evicted())
	}
	if !reflect.DeepEqual(m.IDs(), []string{"r3", "r2"}) {
		t.Fatalf("IDs() = %v", m.IDs())
	}
}

func TestFilters(t *testing.T) {
	m := MustNewMemory(5)
	_ = m.Save(newRun("r1", state.Succeeded))
	_ = m.Save(newRun("r2", state.Failed))
	other := newRun("r3", state.Succeeded)
	other.Workflow = "other"
	_ = m.Save(other)

	if got := m.ByState(state.Succeeded); len(got) != 2 {
		t.Fatalf("ByState(succeeded) returned %d runs", len(got))
	}
	if got := m.ByState(state.Cancelled); len(got) != 0 {
		t.Fatalf("ByState(cancelled) returned %d runs", len(got))
	}
	if got := m.ByWorkflow("ingest"); len(got) != 2 {
		t.Fatalf("ByWorkflow(ingest) returned %d runs", len(got))
	}
	if !reflect.DeepEqual(m.Workflows(), []string{"ingest", "other"}) {
		t.Fatalf("Workflows() = %v", m.Workflows())
	}
	counts := m.Counts()
	if counts[state.Succeeded] != 2 || counts[state.Failed] != 1 || counts[state.Pending] != 0 {
		t.Fatalf("Counts() = %v", counts)
	}
}

func TestPage(t *testing.T) {
	m := MustNewMemory(5)
	for _, id := range []string{"r1", "r2", "r3"} {
		_ = m.Save(newRun(id, state.Succeeded))
	}
	window, total := m.Page(1, 3)
	if total != 3 || len(window) != 2 || window[0].ID != "r2" {
		t.Fatalf("Page(1,3) = %v, %d", window, total)
	}
	if window, _ = m.Page(-1, 99); len(window) != 3 {
		t.Fatalf("Page clamped wrong: %v", window)
	}
	if window, _ = m.Page(2, 1); window != nil {
		t.Fatalf("Page(2,1) = %v", window)
	}
}

func TestAfterExcludesAnchorAndPagesForward(t *testing.T) {
	m := MustNewMemory(16)
	for _, id := range []string{"r1", "r2", "r3", "r4", "r5"} {
		_ = m.Save(newRun(id, state.Succeeded))
	}
	// newest-first order is r5,r4,r3,r2,r1

	// The anchor must never appear in its own next batch.
	first, ok := m.After("r5", 2)
	if !ok || len(first) != 2 || first[0].ID != "r4" || first[1].ID != "r3" {
		t.Fatalf("After(r5,2) = %v, %v", first, ok)
	}

	// A batch ending at the last record yields an empty next batch.
	last, ok := m.After("r2", 2)
	if !ok || len(last) != 1 || last[0].ID != "r1" {
		t.Fatalf("After(r2,2) = %v, %v", last, ok)
	}
	empty, ok := m.After("r1", 2)
	if !ok || len(empty) != 0 {
		t.Fatalf("After(r1,2) = %v, %v; want empty, true", empty, ok)
	}

	// An unknown anchor reports false.
	if _, ok := m.After("nope", 2); ok {
		t.Fatalf("After(unknown) reported true")
	}
	if _, ok := m.After("r5", 0); ok {
		t.Fatalf("After with non-positive limit reported true")
	}
}

// TestAfterWalkVisitsEveryRecordOnce walks the store forward by chaining
// the last id of each batch as the next anchor. It asserts that every
// run is returned exactly once and that the anchor never reappears.
func TestAfterWalkVisitsEveryRecordOnce(t *testing.T) {
	m := MustNewMemory(16)
	const n = 7
	for i := 1; i <= n; i++ {
		_ = m.Save(newRun(fmt.Sprintf("r%d", i), state.Succeeded))
	}

	// newest-first order is r7..r1; anchor on the newest and walk.
	seen := make(map[string]int)
	anchor := "r7"
	const limit = 2
	// Bound the walk so a buggy After (one that re-emits the anchor) fails
	// fast instead of spinning until the test deadline.
	maxSteps := n + 1
	for step := 0; step < maxSteps; step++ {
		batch, ok := m.After(anchor, limit)
		if !ok || len(batch) == 0 {
			break
		}
		for _, run := range batch {
			seen[run.ID]++
		}
		anchor = batch[len(batch)-1].ID
	}

	if len(seen) != n-1 {
		t.Fatalf("walk visited %d runs, want %d", len(seen), n-1)
	}
	for i := 1; i < n; i++ { // r7 is the anchor, never returned
		if seen[fmt.Sprintf("r%d", i)] != 1 {
			t.Errorf("r%d visited %d times", i, seen[fmt.Sprintf("r%d", i)])
		}
	}
	if _, present := seen["r7"]; present {
		t.Errorf("anchor r7 was included in a follow-up batch")
	}
}

func TestOldestAndNewest(t *testing.T) {
	m := MustNewMemory(5)
	if _, ok := m.Oldest(); ok {
		t.Fatalf("Oldest on an empty store reported true")
	}
	if _, ok := m.Newest(); ok {
		t.Fatalf("Newest on an empty store reported true")
	}
	_ = m.Save(newRun("r1", state.Succeeded))
	_ = m.Save(newRun("r2", state.Succeeded))
	oldest, _ := m.Oldest()
	newest, _ := m.Newest()
	if oldest.ID != "r1" || newest.ID != "r2" {
		t.Fatalf("Oldest/Newest = %s/%s", oldest.ID, newest.ID)
	}
}

func TestDeleteAndReset(t *testing.T) {
	m := MustNewMemory(5)
	_ = m.Save(newRun("r1", state.Succeeded))
	_ = m.Save(newRun("r2", state.Succeeded))
	if !m.Delete("r1") {
		t.Fatalf("Delete(r1) = false")
	}
	if m.Delete("r1") {
		t.Fatalf("Delete(r1) twice = true")
	}
	if !reflect.DeepEqual(m.IDs(), []string{"r2"}) {
		t.Fatalf("IDs() after delete = %v", m.IDs())
	}
	m.Reset()
	if m.Len() != 0 || len(m.IDs()) != 0 {
		t.Fatalf("Reset did not empty the store")
	}
}

func TestMustNewMemoryPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatalf("MustNewMemory did not panic")
		}
	}()
	MustNewMemory(0)
}
