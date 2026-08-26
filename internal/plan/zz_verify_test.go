package plan

import (
	"reflect"
	"testing"

	"flowmesh/internal/dag"
)

// TestVerifyCriticalPathIsStableAndLeavesTheGraphAlone checks that the
// critical path breaks ties by insertion order and that querying a plan does
// not change the graph it was derived from.
func TestVerifyCriticalPathIsStableAndLeavesTheGraphAlone(t *testing.T) {
	g := dag.New()
	for _, node := range []string{"start", "zebra", "apple", "end"} {
		if err := g.AddNode(node); err != nil {
			t.Fatalf("AddNode(%s) error: %v", node, err)
		}
	}
	for _, edge := range [][2]string{{"start", "zebra"}, {"start", "apple"}, {"zebra", "end"}, {"apple", "end"}} {
		if err := g.AddEdge(edge[0], edge[1]); err != nil {
			t.Fatalf("AddEdge(%s,%s) error: %v", edge[0], edge[1], err)
		}
	}

	initial, err := g.Successors("start")
	if err != nil {
		t.Fatalf("Successors error: %v", err)
	}
	before := append([]string(nil), initial...)
	if !reflect.DeepEqual(before, []string{"zebra", "apple"}) {
		t.Fatalf("Successors(start) = %v, want [zebra apple]", before)
	}

	p, err := Build(g)
	if err != nil {
		t.Fatalf("Build error: %v", err)
	}
	path, err := p.CriticalPath(g)
	if err != nil {
		t.Fatalf("CriticalPath error: %v", err)
	}
	if want := []string{"start", "zebra", "end"}; !reflect.DeepEqual(path, want) {
		t.Fatalf("CriticalPath() = %v, want %v (ties break by insertion order)", path, want)
	}

	after, err := g.Successors("start")
	if err != nil {
		t.Fatalf("Successors error: %v", err)
	}
	if !reflect.DeepEqual(after, before) {
		t.Fatalf("Successors(start) = %v after planning, was %v", after, before)
	}

	mine, err := g.Successors("start")
	if err != nil {
		t.Fatalf("Successors error: %v", err)
	}
	mine[0] = "tampered"
	again, err := g.Successors("start")
	if err != nil {
		t.Fatalf("Successors error: %v", err)
	}
	if !reflect.DeepEqual(again, before) {
		t.Fatalf("Successors(start) = %v after a caller wrote to an earlier result, want %v", again, before)
	}
}
