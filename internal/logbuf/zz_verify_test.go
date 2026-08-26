package logbuf_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"flowmesh/internal/clock"
	"flowmesh/internal/httpapi"
	"flowmesh/internal/logbuf"
	"flowmesh/internal/store"
)

type logsBody struct {
	Entries []logbuf.Entry `json:"entries"`
	Page    struct {
		Total      int    `json:"total"`
		Offset     int    `json:"offset"`
		Limit      int    `json:"limit"`
		Returned   int    `json:"returned"`
		NextCursor string `json:"next_cursor"`
	} `json:"page"`
}

// TestVerifyNewestFirstLogPage checks that the newest first log order keeps
// every entry exactly once and that the log endpoint paginates against the
// entries it actually matched.
func TestVerifyNewestFirstLogPage(t *testing.T) {
	fake := clock.NewFake()
	ring := logbuf.MustNew(fake, 16)
	ring.Infof("r1", "a", "alpha")
	ring.Infof("r1", "b", "beta")
	ring.Errorf("r2", "c", "gamma")
	ring.Infof("r2", "d", "delta")

	got := ring.Newest(logbuf.Filter{})
	if len(got) != 4 {
		t.Fatalf("Newest returned %d entries, want 4", len(got))
	}
	wantSeq := []uint64{4, 3, 2, 1}
	for i, entry := range got {
		if entry.Seq != wantSeq[i] {
			seqs := make([]uint64, 0, len(got))
			for _, e := range got {
				seqs = append(seqs, e.Seq)
			}
			t.Fatalf("Newest sequence numbers = %v, want %v", seqs, wantSeq)
		}
	}

	api, err := httpapi.New(httpapi.Config{
		Store: store.MustNewMemory(4),
		Logs:  ring,
		Clock: fake,
	})
	if err != nil {
		t.Fatalf("httpapi.New error: %v", err)
	}
	rec := httptest.NewRecorder()
	api.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/logs?run_id=r1&limit=2", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var body logsBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error: %v (body %s)", err, rec.Body.String())
	}
	if len(body.Entries) != 2 || body.Entries[0].Seq != 2 || body.Entries[1].Seq != 1 {
		t.Fatalf("entries = %+v, want the two r1 lines newest first", body.Entries)
	}
	if body.Page.Total != 2 {
		t.Fatalf("page.total = %d, want 2 matching entries", body.Page.Total)
	}
	if body.Page.NextCursor != "" {
		t.Fatalf("page.next_cursor = %q, want none: the page already holds every match", body.Page.NextCursor)
	}
}
