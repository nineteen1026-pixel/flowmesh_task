package dag

import (
	"errors"
	"reflect"
	"testing"
)

func build(t *testing.T, nodes []string, edges [][2]string) *Graph {
	t.Helper()
	g := New()
	for _, node := range nodes {
		if err := g.AddNode(node); err != nil {
			t.Fatalf("AddNode(%s) error: %v", node, err)
		}
	}
	for _, edge := range edges {
		if err := g.AddEdge(edge[0], edge[1]); err != nil {
			t.Fatalf("AddEdge(%s, %s) error: %v", edge[0], edge[1], err)
		}
	}
	return g
}

func TestAddNodeValidation(t *testing.T) {
	g := New()
	if err := g.AddNode(""); !errors.Is(err, ErrEmptyName) {
		t.Fatalf("AddNode(\"\") error = %v", err)
	}
	if err := g.AddNode("a"); err != nil {
		t.Fatalf("AddNode(a) error: %v", err)
	}
	var dup *DuplicateNodeError
	if err := g.AddNode("a"); !errors.As(err, &dup) {
		t.Fatalf("duplicate AddNode error = %v", err)
	}
	if g.Len() != 1 {
		t.Fatalf("Len() = %d, want 1", g.Len())
	}
}

func TestAddEdgeValidation(t *testing.T) {
	g := build(t, []string{"a", "b"}, nil)
	var missing *MissingNodeError
	if err := g.AddEdge("a", "z"); !errors.As(err, &missing) {
		t.Fatalf("edge to unknown node error = %v", err)
	}
	if err := g.AddEdge("z", "a"); !errors.As(err, &missing) {
		t.Fatalf("edge from unknown node error = %v", err)
	}
	var self *SelfEdgeError
	if err := g.AddEdge("a", "a"); !errors.As(err, &self) {
		t.Fatalf("self edge error = %v", err)
	}
	if err := g.AddEdge("a", "b"); err != nil {
		t.Fatalf("AddEdge error: %v", err)
	}
	if err := g.AddEdge("a", "b"); err != nil {
		t.Fatalf("duplicate AddEdge should be a no-op, got %v", err)
	}
	if g.EdgeCount() != 1 {
		t.Fatalf("EdgeCount() = %d, want 1", g.EdgeCount())
	}
	if !g.HasEdge("a", "b") || g.HasEdge("b", "a") {
		t.Fatalf("HasEdge is wrong")
	}
}

func TestNeighbourQueries(t *testing.T) {
	g := build(t, []string{"a", "b", "c", "d"}, [][2]string{{"a", "b"}, {"a", "c"}, {"b", "d"}, {"c", "d"}})

	succ, err := g.Successors("a")
	if err != nil {
		t.Fatalf("Successors error: %v", err)
	}
	if !reflect.DeepEqual(succ, []string{"b", "c"}) {
		t.Fatalf("Successors(a) = %v", succ)
	}
	pred, err := g.Predecessors("d")
	if err != nil {
		t.Fatalf("Predecessors error: %v", err)
	}
	if !reflect.DeepEqual(pred, []string{"b", "c"}) {
		t.Fatalf("Predecessors(d) = %v", pred)
	}
	if in, _ := g.InDegree("d"); in != 2 {
		t.Fatalf("InDegree(d) = %d", in)
	}
	if out, _ := g.OutDegree("a"); out != 2 {
		t.Fatalf("OutDegree(a) = %d", out)
	}
	if _, err := g.Successors("zz"); err == nil {
		t.Fatalf("Successors of unknown node did not fail")
	}
	if _, err := g.Predecessors("zz"); err == nil {
		t.Fatalf("Predecessors of unknown node did not fail")
	}
	if _, err := g.InDegree("zz"); err == nil {
		t.Fatalf("InDegree of unknown node did not fail")
	}
	if _, err := g.OutDegree("zz"); err == nil {
		t.Fatalf("OutDegree of unknown node did not fail")
	}
	if !reflect.DeepEqual(g.Roots(), []string{"a"}) {
		t.Fatalf("Roots() = %v", g.Roots())
	}
	if !reflect.DeepEqual(g.Leaves(), []string{"d"}) {
		t.Fatalf("Leaves() = %v", g.Leaves())
	}
}

func TestSuccessorsDoesNotAliasOrMutate(t *testing.T) {
	// Insertion order zebra before apple so the sorted neighbours keep
	// zebra first.
	g := build(t, []string{"start", "zebra", "apple", "end"},
		[][2]string{{"start", "zebra"}, {"start", "apple"}, {"zebra", "end"}, {"apple", "end"}})

	succ, err := g.Successors("start")
	if err != nil {
		t.Fatalf("Successors error: %v", err)
	}
	if !reflect.DeepEqual(succ, []string{"zebra", "apple"}) {
		t.Fatalf("Successors(start) = %v, want [zebra apple]", succ)
	}

	// Mutating the returned slice must not reach the graph's internals.
	succ[0] = "MUTATED"
	succ2, err := g.Successors("start")
	if err != nil {
		t.Fatalf("Successors error: %v", err)
	}
	if succ2[0] == "MUTATED" {
		t.Fatalf("Successors returned an aliased slice: caller mutation leaked into the graph (%v)", succ2)
	}
	if !reflect.DeepEqual(succ2, []string{"zebra", "apple"}) {
		t.Fatalf("Successors(start) after mutation = %v, want [zebra apple]", succ2)
	}
}

func TestSuccessorsStableAcrossQueries(t *testing.T) {
	// Repeated read-only queries must not change the graph's neighbour
	// order. Regression for a query that sorted its output in place.
	g := build(t, []string{"start", "zebra", "apple"},
		[][2]string{{"start", "apple"}, {"start", "zebra"}})

	want := []string{"zebra", "apple"}
	for i := 0; i < 5; i++ {
		succ, err := g.Successors("start")
		if err != nil {
			t.Fatalf("Successors error: %v", err)
		}
		if !reflect.DeepEqual(succ, want) {
			t.Fatalf("Successors(start) on call %d = %v, want %v", i, succ, want)
		}
	}
}

func TestTopoSortDeterministic(t *testing.T) {
	g := build(t, []string{"a", "b", "c", "d"}, [][2]string{{"a", "b"}, {"a", "c"}, {"b", "d"}, {"c", "d"}})
	order, err := g.TopoSort()
	if err != nil {
		t.Fatalf("TopoSort error: %v", err)
	}
	want := []string{"a", "b", "c", "d"}
	if !reflect.DeepEqual(order, want) {
		t.Fatalf("TopoSort() = %v, want %v", order, want)
	}
	for i := 0; i < 5; i++ {
		again, _ := g.TopoSort()
		if !reflect.DeepEqual(order, again) {
			t.Fatalf("TopoSort is not deterministic: %v vs %v", order, again)
		}
	}
}

func TestCycleDetection(t *testing.T) {
	g := build(t, []string{"a", "b", "c"}, [][2]string{{"a", "b"}, {"b", "c"}, {"c", "a"}})
	if g.Acyclic() {
		t.Fatalf("Acyclic() = true for a cyclic graph")
	}
	cycle := g.FindCycle()
	if len(cycle) < 2 {
		t.Fatalf("FindCycle() = %v", cycle)
	}
	if cycle[0] != cycle[len(cycle)-1] {
		t.Fatalf("cycle path %v does not close", cycle)
	}
	var cycleErr *CycleError
	if err := g.Validate(); !errors.As(err, &cycleErr) {
		t.Fatalf("Validate() error = %v, want CycleError", err)
	}
	if _, err := g.TopoSort(); err == nil {
		t.Fatalf("TopoSort accepted a cyclic graph")
	}
	if _, err := g.Levels(); err == nil {
		t.Fatalf("Levels accepted a cyclic graph")
	}
}

func TestAcyclicGraphHasNoCycle(t *testing.T) {
	g := build(t, []string{"a", "b"}, [][2]string{{"a", "b"}})
	if !g.Acyclic() {
		t.Fatalf("Acyclic() = false")
	}
	if err := g.Validate(); err != nil {
		t.Fatalf("Validate() error: %v", err)
	}
}

func TestLevels(t *testing.T) {
	g := build(t, []string{"a", "b", "c", "d", "e"},
		[][2]string{{"a", "c"}, {"b", "c"}, {"c", "d"}, {"a", "e"}})
	levels, err := g.Levels()
	if err != nil {
		t.Fatalf("Levels error: %v", err)
	}
	want := [][]string{{"a", "b"}, {"c", "e"}, {"d"}}
	if !reflect.DeepEqual(levels, want) {
		t.Fatalf("Levels() = %v, want %v", levels, want)
	}
}

func TestAncestorsAndDescendants(t *testing.T) {
	g := build(t, []string{"a", "b", "c", "d"}, [][2]string{{"a", "b"}, {"b", "c"}, {"c", "d"}})
	anc, err := g.Ancestors("d")
	if err != nil {
		t.Fatalf("Ancestors error: %v", err)
	}
	if !reflect.DeepEqual(anc, []string{"a", "b", "c"}) {
		t.Fatalf("Ancestors(d) = %v", anc)
	}
	desc, err := g.Descendants("a")
	if err != nil {
		t.Fatalf("Descendants error: %v", err)
	}
	if !reflect.DeepEqual(desc, []string{"b", "c", "d"}) {
		t.Fatalf("Descendants(a) = %v", desc)
	}
	if _, err := g.Ancestors("nope"); err == nil {
		t.Fatalf("Ancestors of unknown node did not fail")
	}
}

func TestCloneIsIndependent(t *testing.T) {
	g := build(t, []string{"a", "b"}, [][2]string{{"a", "b"}})
	c := g.Clone()
	if err := c.AddNode("z"); err != nil {
		t.Fatalf("AddNode on clone error: %v", err)
	}
	if g.Has("z") {
		t.Fatalf("clone leaked a node into the original")
	}
	if c.EdgeCount() != g.EdgeCount() {
		t.Fatalf("clone lost edges")
	}
	if !reflect.DeepEqual(g.Nodes(), []string{"a", "b"}) {
		t.Fatalf("Nodes() = %v", g.Nodes())
	}
}

func TestEdgesSorted(t *testing.T) {
	g := build(t, []string{"a", "b", "c"}, [][2]string{{"b", "c"}, {"a", "c"}, {"a", "b"}})
	edges := g.Edges()
	want := []Edge{{From: "a", To: "b"}, {From: "a", To: "c"}, {From: "b", To: "c"}}
	if !reflect.DeepEqual(edges, want) {
		t.Fatalf("Edges() = %v, want %v", edges, want)
	}
}
