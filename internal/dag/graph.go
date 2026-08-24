// Package dag implements the directed acyclic graph that backs a
// workflow: node registration, edge insertion, neighbour queries, cycle
// detection and topological ordering.
package dag

import (
	"errors"
	"fmt"
	"sort"
)

// ErrEmptyName is returned when a node name is blank.
var ErrEmptyName = errors.New("dag: node name must not be empty")

// DuplicateNodeError reports a node registered twice.
type DuplicateNodeError struct {
	Name string
}

func (e *DuplicateNodeError) Error() string {
	return fmt.Sprintf("dag: duplicate node %q", e.Name)
}

// MissingNodeError reports a reference to a node that was never added.
type MissingNodeError struct {
	Name string
}

func (e *MissingNodeError) Error() string {
	return fmt.Sprintf("dag: unknown node %q", e.Name)
}

// SelfEdgeError reports an edge whose endpoints are the same node.
type SelfEdgeError struct {
	Name string
}

func (e *SelfEdgeError) Error() string {
	return fmt.Sprintf("dag: self edge on node %q", e.Name)
}

// CycleError reports a cycle discovered while validating the graph. The
// Path field starts and ends at the same node.
type CycleError struct {
	Path []string
}

func (e *CycleError) Error() string {
	return fmt.Sprintf("dag: cycle detected: %s", joinPath(e.Path))
}

// Edge is a directed dependency: From must finish before To may start.
type Edge struct {
	From string
	To   string
}

// Graph is a mutable directed graph keyed by node name. Insertion order
// is preserved so that every derived ordering is deterministic.
type Graph struct {
	names    []string
	index    map[string]int
	outgoing map[string][]string
	incoming map[string][]string
	edges    map[Edge]struct{}
}

// New returns an empty graph.
func New() *Graph {
	return &Graph{
		index:    make(map[string]int),
		outgoing: make(map[string][]string),
		incoming: make(map[string][]string),
		edges:    make(map[Edge]struct{}),
	}
}

// AddNode registers a node. Adding the same name twice is an error.
func (g *Graph) AddNode(name string) error {
	if name == "" {
		return ErrEmptyName
	}
	if _, ok := g.index[name]; ok {
		return &DuplicateNodeError{Name: name}
	}
	g.index[name] = len(g.names)
	g.names = append(g.names, name)
	return nil
}

// Has reports whether name is a known node.
func (g *Graph) Has(name string) bool {
	_, ok := g.index[name]
	return ok
}

// Len reports the number of nodes.
func (g *Graph) Len() int { return len(g.names) }

// EdgeCount reports the number of distinct edges.
func (g *Graph) EdgeCount() int { return len(g.edges) }

// Nodes lists node names in insertion order.
func (g *Graph) Nodes() []string {
	out := make([]string, len(g.names))
	copy(out, g.names)
	return out
}

// AddEdge records that from must complete before to. Duplicate edges
// are accepted and collapsed into a single edge.
func (g *Graph) AddEdge(from, to string) error {
	if !g.Has(from) {
		return &MissingNodeError{Name: from}
	}
	if !g.Has(to) {
		return &MissingNodeError{Name: to}
	}
	if from == to {
		return &SelfEdgeError{Name: from}
	}
	edge := Edge{From: from, To: to}
	if _, ok := g.edges[edge]; ok {
		return nil
	}
	g.edges[edge] = struct{}{}
	g.outgoing[from] = append(g.outgoing[from], to)
	g.incoming[to] = append(g.incoming[to], from)
	return nil
}

// HasEdge reports whether the exact edge from -> to exists.
func (g *Graph) HasEdge(from, to string) bool {
	_, ok := g.edges[Edge{From: from, To: to}]
	return ok
}

// Edges lists every edge sorted by endpoint insertion order.
func (g *Graph) Edges() []Edge {
	out := make([]Edge, 0, len(g.edges))
	for edge := range g.edges {
		out = append(out, edge)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].From != out[j].From {
			return g.index[out[i].From] < g.index[out[j].From]
		}
		return g.index[out[i].To] < g.index[out[j].To]
	})
	return out
}

// Successors lists the nodes that directly depend on name, in insertion
// order. The returned slice is a copy and does not alias the graph's
// internal storage, so callers may mutate it freely.
func (g *Graph) Successors(name string) ([]string, error) {
	if !g.Has(name) {
		return nil, &MissingNodeError{Name: name}
	}
	return g.sorted(g.outgoing[name]), nil
}

// Predecessors lists the nodes that name directly depends on.
func (g *Graph) Predecessors(name string) ([]string, error) {
	if !g.Has(name) {
		return nil, &MissingNodeError{Name: name}
	}
	return g.sorted(g.incoming[name]), nil
}

// InDegree reports how many direct dependencies name has.
func (g *Graph) InDegree(name string) (int, error) {
	if !g.Has(name) {
		return 0, &MissingNodeError{Name: name}
	}
	return len(g.incoming[name]), nil
}

// OutDegree reports how many nodes directly depend on name.
func (g *Graph) OutDegree(name string) (int, error) {
	if !g.Has(name) {
		return 0, &MissingNodeError{Name: name}
	}
	return len(g.outgoing[name]), nil
}

// Roots lists nodes without dependencies, in insertion order.
func (g *Graph) Roots() []string {
	var out []string
	for _, name := range g.names {
		if len(g.incoming[name]) == 0 {
			out = append(out, name)
		}
	}
	return out
}

// Leaves lists nodes that nothing depends on, in insertion order.
func (g *Graph) Leaves() []string {
	var out []string
	for _, name := range g.names {
		if len(g.outgoing[name]) == 0 {
			out = append(out, name)
		}
	}
	return out
}

// Clone returns a deep copy of the graph.
func (g *Graph) Clone() *Graph {
	c := New()
	for _, name := range g.names {
		_ = c.AddNode(name)
	}
	for _, edge := range g.Edges() {
		_ = c.AddEdge(edge.From, edge.To)
	}
	return c
}

func (g *Graph) sorted(names []string) []string {
	out := make([]string, len(names))
	copy(out, names)
	sort.SliceStable(out, func(i, j int) bool { return g.index[out[i]] < g.index[out[j]] })
	return out
}

func joinPath(path []string) string {
	if len(path) == 0 {
		return "<empty>"
	}
	joined := path[0]
	for _, name := range path[1:] {
		joined += " -> " + name
	}
	return joined
}
