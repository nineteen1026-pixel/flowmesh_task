package idgen

import (
	"errors"
	"strings"
	"sync"
	"testing"
)

func TestNewRejectsEmptyPrefix(t *testing.T) {
	if _, err := New("  ", "salt"); !errors.Is(err, ErrEmptyPrefix) {
		t.Fatalf("New(blank) error = %v, want ErrEmptyPrefix", err)
	}
}

func TestNextIsMonotonic(t *testing.T) {
	g := MustNew("run", "salt")
	first := g.Next()
	second := g.Next()
	if first == second {
		t.Fatalf("Next() returned the same id twice: %s", first)
	}
	a, err := Parse(first)
	if err != nil {
		t.Fatalf("Parse(%q) error: %v", first, err)
	}
	b, err := Parse(second)
	if err != nil {
		t.Fatalf("Parse(%q) error: %v", second, err)
	}
	if a.Seq != 1 || b.Seq != 2 {
		t.Fatalf("sequence numbers = %d, %d; want 1, 2", a.Seq, b.Seq)
	}
	if g.Count() != 2 {
		t.Fatalf("Count() = %d, want 2", g.Count())
	}
	if a.Prefix != "run" {
		t.Fatalf("prefix = %q, want run", a.Prefix)
	}
}

func TestSaltChangesHashOnly(t *testing.T) {
	a := MustNew("run", "one").Next()
	b := MustNew("run", "two").Next()
	if a == b {
		t.Fatalf("different salts produced the same id %q", a)
	}
	pa, _ := Parse(a)
	pb, _ := Parse(b)
	if pa.Seq != pb.Seq || pa.Prefix != pb.Prefix {
		t.Fatalf("salt changed more than the hash: %+v vs %+v", pa, pb)
	}
}

func TestNextForDiscriminator(t *testing.T) {
	g := MustNew("task", "salt")
	a := g.NextFor("alpha")
	g.Reset()
	b := g.NextFor("beta")
	if a == b {
		t.Fatalf("discriminator did not change the id: %s", a)
	}
}

func TestParseRejectsMalformed(t *testing.T) {
	bad := []string{"", "run", "run-1", "run-00001-zzzzzz", "run-abc-123456", "-00001-abcdef"}
	for _, raw := range bad {
		if _, err := Parse(raw); !errors.Is(err, ErrMalformedID) {
			t.Errorf("Parse(%q) error = %v, want ErrMalformedID", raw, err)
		}
	}
}

func TestParseKeepsHyphenatedPrefix(t *testing.T) {
	g := MustNew("daily-ingest", "salt")
	id, err := Parse(g.Next())
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	if id.Prefix != "daily-ingest" {
		t.Fatalf("prefix = %q", id.Prefix)
	}
	if !HasPrefix(id.String(), "daily-ingest") {
		t.Fatalf("HasPrefix failed for %q", id.String())
	}
	if HasPrefix("garbage", "daily-ingest") {
		t.Fatalf("HasPrefix accepted garbage")
	}
}

func TestShortHashIsStable(t *testing.T) {
	first := ShortHash("flowmesh")
	if first != ShortHash("flowmesh") {
		t.Fatalf("ShortHash is not deterministic")
	}
	if len(first) != hashWidth {
		t.Fatalf("ShortHash width = %d, want %d", len(first), hashWidth)
	}
	if ShortHash("flowmesh") == ShortHash("flowmesk") {
		t.Fatalf("ShortHash collided on similar inputs")
	}
}

func TestConcurrentNextIsUnique(t *testing.T) {
	g := MustNew("run", "salt")
	const workers = 16
	const perWorker = 32

	var wg sync.WaitGroup
	results := make(chan string, workers*perWorker)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perWorker; j++ {
				results <- g.Next()
			}
		}()
	}
	wg.Wait()
	close(results)

	seen := make(map[string]bool, workers*perWorker)
	for id := range results {
		if seen[id] {
			t.Fatalf("duplicate id %q", id)
		}
		seen[id] = true
		if !strings.HasPrefix(id, "run-") {
			t.Fatalf("id %q lost its prefix", id)
		}
	}
	if len(seen) != workers*perWorker {
		t.Fatalf("got %d unique ids, want %d", len(seen), workers*perWorker)
	}
}
