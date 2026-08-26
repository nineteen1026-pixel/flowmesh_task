package cursor_test

import (
	"reflect"
	"testing"
	"time"

	"flowmesh/internal/cursor"
	"flowmesh/internal/model"
	"flowmesh/internal/state"
	"flowmesh/internal/store"
)

func verifyRun(id string) *model.Run {
	at := time.Unix(1700000000, 0).UTC()
	return &model.Run{ID: id, Workflow: "ingest", Version: "1", State: state.Succeeded, CreatedAt: at}
}

// TestVerifyPagingVisitsEveryRunOnce checks that both paging styles land on
// the right position: an offset cursor advances by the rows it handed out and
// a keyset page starts behind its anchor.
func TestVerifyPagingVisitsEveryRunOnce(t *testing.T) {
	c, err := cursor.New(0, 5)
	if err != nil {
		t.Fatalf("cursor.New error: %v", err)
	}
	next, ok := c.Next(3, 12)
	if !ok {
		t.Fatalf("Next(3, 12) reported no further page")
	}
	if next.Offset != 3 || next.Limit != 5 {
		t.Fatalf("Next(3, 12) = %+v, want offset 3 limit 5", next)
	}
	if last, more := c.Next(5, 5); more {
		t.Fatalf("Next(5, 5) = %+v, %v, want no further page", last, more)
	}

	m := store.MustNewMemory(8)
	for _, id := range []string{"r1", "r2", "r3", "r4", "r5"} {
		if err := m.Save(verifyRun(id)); err != nil {
			t.Fatalf("Save(%s) error: %v", id, err)
		}
	}
	page, found := m.After("r3", 2)
	if !found {
		t.Fatalf("After(r3, 2) did not find the anchor run")
	}
	got := make([]string, 0, len(page))
	for _, run := range page {
		got = append(got, run.ID)
	}
	if want := []string{"r2", "r1"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("After(r3, 2) = %v, want %v (newest first, anchor excluded)", got, want)
	}
	if tail, found := m.After("r1", 2); !found || len(tail) != 0 {
		t.Fatalf("After(r1, 2) = %v, %v, want an empty page", ids(tail), found)
	}
}

func ids(runs []*model.Run) []string {
	out := make([]string, 0, len(runs))
	for _, run := range runs {
		out = append(out, run.ID)
	}
	return out
}
