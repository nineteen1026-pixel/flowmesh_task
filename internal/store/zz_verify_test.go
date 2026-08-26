package store

import (
	"errors"
	"testing"
	"time"

	"flowmesh/internal/codec"
	"flowmesh/internal/model"
)

// TestVerifySnapshotBatchRejectsEmptyRuns checks that a batch export refuses
// a missing run instead of writing a placeholder, and that an import never
// lands a run without an identifier in the store.
func TestVerifySnapshotBatchRejectsEmptyRuns(t *testing.T) {
	at := time.Unix(1700000000, 0).UTC()
	wf := &model.Workflow{
		Name:        "ingest",
		Version:     "1.0.0",
		MaxParallel: 1,
		Tasks:       []model.Task{{Name: "a", Type: "extract"}},
	}
	good := model.NewRun("r1", wf, at)

	if _, err := codec.EncodeAll([]*model.Run{good, nil}, at); !errors.Is(err, codec.ErrNilRun) {
		t.Fatalf("EncodeAll with a missing run error = %v, want codec.ErrNilRun", err)
	}

	payload, err := codec.Encode(good, at)
	if err != nil {
		t.Fatalf("Encode error: %v", err)
	}
	empty := []byte(`{"version":2,"encoded_at":"2023-11-14T22:13:20Z","run":null}`)

	m := MustNewMemory(4)
	saved, err := m.Import([][]byte{payload, empty})
	if err == nil {
		t.Fatalf("Import accepted a snapshot without a run: saved %d, store holds %v", saved, m.IDs())
	}
	if !errors.Is(err, ErrEmptyID) {
		t.Fatalf("Import error = %v, want ErrEmptyID", err)
	}
	if m.Len() != 1 {
		t.Fatalf("store holds %d runs (%v), want only the valid one", m.Len(), m.IDs())
	}
	if m.Has("") {
		t.Fatalf("store holds a run without an id: %v", m.IDs())
	}
}
