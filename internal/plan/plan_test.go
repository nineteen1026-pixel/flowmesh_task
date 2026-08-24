package plan

import (
	"errors"
	"reflect"
	"testing"

	"flowmesh/internal/dag"
)

func build(t *testing.T, nodes []string, edges [][2]string) *dag.Graph {
	t.Helper()
	g := dag.New()
	for _, node := range nodes {
		if err := g.AddNode(node); err != nil {
			t.Fatalf("AddNode(%s): %v", node, err)
		}
	}
	for _, edge := range edges {
		if err := g.AddEdge(edge[0], edge[1]); err != nil {
			t.Fatalf("AddEdge(%s,%s): %v", edge[0], edge[1], err)
		}
	}
	return g
}

func diamond(t *testing.T) *dag.Graph {
	t.Helper()
	return build(t, []string{"a", "b", "c", "d"},
		[][2]string{{"a", "b"}, {"a", "c"}, {"b", "d"}, {"c", "d"}})
}

func TestBuildRejectsEmptyGraph(t *testing.T) {
	if _, err := Build(nil); !errors.Is(err, ErrEmptyGraph) {
		t.Fatalf("Build(nil) error = %v", err)
	}
	if _, err := Build(dag.New()); !errors.Is(err, ErrEmptyGraph) {
		t.Fatalf("Build(empty) error = %v", err)
	}
}

func TestBuildRejectsCycle(t *testing.T) {
	g := build(t, []string{"a", "b"}, [][2]string{{"a", "b"}, {"b", "a"}})
	if _, err := Build(g); err == nil {
		t.Fatalf("Build accepted a cyclic graph")
	}
}

func TestBatches(t *testing.T) {
	p, err := Build(diamond(t))
	if err != nil {
		t.Fatalf("Build error: %v", err)
	}
	batches := p.Batches()
	want := [][]string{{"a"}, {"b", "c"}, {"d"}}
	if len(batches) != len(want) {
		t.Fatalf("BatchCount = %d, want %d", len(batches), len(want))
	}
	for i, batch := range batches {
		if batch.Index != i {
			t.Errorf("batch %d has index %d", i, batch.Index)
		}
		if !reflect.DeepEqual(batch.Nodes, want[i]) {
			t.Errorf("batch %d = %v, want %v", i, batch.Nodes, want[i])
		}
	}
	if p.NodeCount() != 4 {
		t.Fatalf("NodeCount = %d", p.NodeCount())
	}
	if !batches[1].Contains("c") || batches[1].Contains("a") {
		t.Fatalf("Contains is wrong for batch 1")
	}
	if batches[1].Size() != 2 {
		t.Fatalf("Size = %d", batches[1].Size())
	}
}

func TestBatchesAreCopies(t *testing.T) {
	p, err := Build(diamond(t))
	if err != nil {
		t.Fatalf("Build error: %v", err)
	}
	first := p.Batches()
	first[0].Nodes[0] = "mutated"
	second := p.Batches()
	if second[0].Nodes[0] != "a" {
		t.Fatalf("Batches() leaked internal state: %v", second[0].Nodes)
	}
}

func TestShapeMetrics(t *testing.T) {
	p, err := Build(diamond(t))
	if err != nil {
		t.Fatalf("Build error: %v", err)
	}
	if got := p.Width(); got != 2 {
		t.Fatalf("Width() = %d, want 2", got)
	}
	if got := p.CriticalPathLength(); got != 3 {
		t.Fatalf("CriticalPathLength() = %d, want 3", got)
	}
	stats := p.Stats()
	if stats.Nodes != 4 || stats.Batches != 3 || stats.Width != 2 {
		t.Fatalf("Stats() = %+v", stats)
	}
	if stats.AvgBatchSize < 1.33 || stats.AvgBatchSize > 1.34 {
		t.Fatalf("AvgBatchSize = %v", stats.AvgBatchSize)
	}
}

func TestLookups(t *testing.T) {
	p, err := Build(diamond(t))
	if err != nil {
		t.Fatalf("Build error: %v", err)
	}
	if idx, err := p.BatchOf("d"); err != nil || idx != 2 {
		t.Fatalf("BatchOf(d) = %d, %v", idx, err)
	}
	if depth, err := p.Depth("b"); err != nil || depth != 1 {
		t.Fatalf("Depth(b) = %d, %v", depth, err)
	}
	if height, err := p.Height("a"); err != nil || height != 2 {
		t.Fatalf("Height(a) = %d, %v", height, err)
	}
	var unknown *UnknownNodeError
	if _, err := p.BatchOf("zz"); !errors.As(err, &unknown) {
		t.Fatalf("BatchOf(zz) error = %v", err)
	}
	if _, err := p.Depth("zz"); err == nil {
		t.Fatalf("Depth(zz) did not fail")
	}
	if _, err := p.Height("zz"); err == nil {
		t.Fatalf("Height(zz) did not fail")
	}
}

func TestCriticalPath(t *testing.T) {
	g := build(t, []string{"a", "b", "c", "d", "e"},
		[][2]string{{"a", "b"}, {"b", "c"}, {"c", "d"}, {"a", "e"}})
	p, err := Build(g)
	if err != nil {
		t.Fatalf("Build error: %v", err)
	}
	path, err := p.CriticalPath(g)
	if err != nil {
		t.Fatalf("CriticalPath error: %v", err)
	}
	want := []string{"a", "b", "c", "d"}
	if !reflect.DeepEqual(path, want) {
		t.Fatalf("CriticalPath() = %v, want %v", path, want)
	}
	if _, err := p.CriticalPath(nil); !errors.Is(err, ErrEmptyGraph) {
		t.Fatalf("CriticalPath(nil) error = %v", err)
	}
}

func TestCriticalPathTieBreaksByInsertionOrder(t *testing.T) {
	// Two equal-length branches from start to end. Insertion order keeps
	// zebra before apple, so the critical path must walk through zebra.
	g := build(t, []string{"start", "zebra", "apple", "end"},
		[][2]string{{"start", "zebra"}, {"start", "apple"}, {"zebra", "end"}, {"apple", "end"}})
	p, err := Build(g)
	if err != nil {
		t.Fatalf("Build error: %v", err)
	}
	path, err := p.CriticalPath(g)
	if err != nil {
		t.Fatalf("CriticalPath error: %v", err)
	}
	want := []string{"start", "zebra", "end"}
	if !reflect.DeepEqual(path, want) {
		t.Fatalf("CriticalPath() = %v, want %v (insertion order tie-break)", path, want)
	}
}

func TestCriticalPathDoesNotMutateGraph(t *testing.T) {
	// A read-only critical path query must not change the graph's own
	// neighbour ordering. Regression for a query that re-sorted the
	// graph's successor slice in place.
	g := build(t, []string{"start", "zebra", "apple", "end"},
		[][2]string{{"start", "apple"}, {"start", "zebra"}, {"zebra", "end"}, {"apple", "end"}})
	p, err := Build(g)
	if err != nil {
		t.Fatalf("Build error: %v", err)
	}
	before, err := g.Successors("start")
	if err != nil {
		t.Fatalf("Successors error: %v", err)
	}
	want := []string{"zebra", "apple"}
	if !reflect.DeepEqual(before, want) {
		t.Fatalf("Successors(start) before query = %v, want %v", before, want)
	}

	if _, err := p.CriticalPath(g); err != nil {
		t.Fatalf("CriticalPath error: %v", err)
	}

	after, err := g.Successors("start")
	if err != nil {
		t.Fatalf("Successors error: %v", err)
	}
	if !reflect.DeepEqual(after, want) {
		t.Fatalf("Successors(start) after CriticalPath = %v, want %v (query must not mutate graph)", after, want)
	}
}

func TestOrderAndSortedNodes(t *testing.T) {
	p, err := Build(diamond(t))
	if err != nil {
		t.Fatalf("Build error: %v", err)
	}
	if !reflect.DeepEqual(p.Order(), []string{"a", "b", "c", "d"}) {
		t.Fatalf("Order() = %v", p.Order())
	}
	if !reflect.DeepEqual(p.SortedNodes(), []string{"a", "b", "c", "d"}) {
		t.Fatalf("SortedNodes() = %v", p.SortedNodes())
	}
}

func TestSlice(t *testing.T) {
	p, err := Build(diamond(t))
	if err != nil {
		t.Fatalf("Build error: %v", err)
	}
	if got := p.Slice(1, 3); len(got) != 2 || got[0].Index != 1 {
		t.Fatalf("Slice(1,3) = %v", got)
	}
	if got := p.Slice(-5, 99); len(got) != 3 {
		t.Fatalf("Slice clamped wrong: %v", got)
	}
	if got := p.Slice(2, 1); got != nil {
		t.Fatalf("Slice(2,1) = %v, want nil", got)
	}
}
