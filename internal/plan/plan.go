// Package plan turns a dependency graph into an execution plan: an
// ordered list of batches that may each run concurrently, plus the
// derived shape metrics used by the scheduler and the operator view.
package plan

import (
	"errors"
	"fmt"
	"sort"

	"flowmesh/internal/dag"
)

// ErrEmptyGraph is returned when a plan is requested for a graph
// without any node.
var ErrEmptyGraph = errors.New("plan: graph has no nodes")

// UnknownNodeError reports a lookup for a node outside the plan.
type UnknownNodeError struct {
	Name string
}

func (e *UnknownNodeError) Error() string {
	return fmt.Sprintf("plan: unknown node %q", e.Name)
}

// Batch is one concurrency wave of the plan.
type Batch struct {
	Index int
	Nodes []string
}

// Size reports how many nodes the batch holds.
func (b Batch) Size() int { return len(b.Nodes) }

// Contains reports whether the batch holds name.
func (b Batch) Contains(name string) bool {
	for _, node := range b.Nodes {
		if node == name {
			return true
		}
	}
	return false
}

// Plan is an immutable execution plan derived from a graph.
type Plan struct {
	batches []Batch
	batchOf map[string]int
	order   []string
	depth   map[string]int
	height  map[string]int
}

// Build derives an execution plan from g. It fails when the graph is
// empty or cyclic.
func Build(g *dag.Graph) (*Plan, error) {
	if g == nil || g.Len() == 0 {
		return nil, ErrEmptyGraph
	}
	levels, err := g.Levels()
	if err != nil {
		return nil, err
	}
	order, err := g.TopoSort()
	if err != nil {
		return nil, err
	}

	p := &Plan{
		batchOf: make(map[string]int, g.Len()),
		order:   order,
		depth:   make(map[string]int, g.Len()),
		height:  make(map[string]int, g.Len()),
	}
	for i, nodes := range levels {
		batch := Batch{Index: i, Nodes: append([]string(nil), nodes...)}
		p.batches = append(p.batches, batch)
		for _, node := range nodes {
			p.batchOf[node] = i
			p.depth[node] = i
		}
	}

	for i := len(order) - 1; i >= 0; i-- {
		node := order[i]
		successors, err := g.Successors(node)
		if err != nil {
			return nil, err
		}
		best := 0
		for _, next := range successors {
			if p.height[next]+1 > best {
				best = p.height[next] + 1
			}
		}
		p.height[node] = best
	}
	return p, nil
}

// Batches lists every batch in execution order.
func (p *Plan) Batches() []Batch {
	out := make([]Batch, len(p.batches))
	for i, batch := range p.batches {
		out[i] = Batch{Index: batch.Index, Nodes: append([]string(nil), batch.Nodes...)}
	}
	return out
}

// BatchCount reports how many batches the plan holds.
func (p *Plan) BatchCount() int { return len(p.batches) }

// NodeCount reports how many nodes the plan covers.
func (p *Plan) NodeCount() int { return len(p.batchOf) }

// Order returns the flattened topological order of the plan.
func (p *Plan) Order() []string {
	out := make([]string, len(p.order))
	copy(out, p.order)
	return out
}

// BatchOf reports the batch index a node belongs to.
func (p *Plan) BatchOf(name string) (int, error) {
	idx, ok := p.batchOf[name]
	if !ok {
		return 0, &UnknownNodeError{Name: name}
	}
	return idx, nil
}

// Depth reports the longest dependency chain ending at name.
func (p *Plan) Depth(name string) (int, error) {
	d, ok := p.depth[name]
	if !ok {
		return 0, &UnknownNodeError{Name: name}
	}
	return d, nil
}

// Height reports the longest dependency chain starting at name.
func (p *Plan) Height(name string) (int, error) {
	h, ok := p.height[name]
	if !ok {
		return 0, &UnknownNodeError{Name: name}
	}
	return h, nil
}

// CriticalPathLength reports the number of nodes on the longest chain,
// which is also the minimum number of sequential waves required.
func (p *Plan) CriticalPathLength() int { return len(p.batches) }

// Width reports the largest batch size, an upper bound on useful
// parallelism.
func (p *Plan) Width() int {
	best := 0
	for _, batch := range p.batches {
		if batch.Size() > best {
			best = batch.Size()
		}
	}
	return best
}

// CriticalPath returns one longest chain through the plan. Ties are
// broken by topological order, so the result is deterministic.
func (p *Plan) CriticalPath(g *dag.Graph) ([]string, error) {
	if g == nil || g.Len() == 0 {
		return nil, ErrEmptyGraph
	}
	var start string
	bestHeight := -1
	for _, node := range p.order {
		if h := p.height[node]; h > bestHeight {
			bestHeight = h
			start = node
		}
	}
	if start == "" {
		return nil, ErrEmptyGraph
	}

	path := []string{start}
	current := start
	for p.height[current] > 0 {
		successors, err := g.Successors(current)
		if err != nil {
			return nil, err
		}
		// Successors is already in insertion / topological order, which is
		// the documented tie-break for the critical path. Walk it in that
		// order and take the first node whose height is one below the
		// current node's.
		next := ""
		for _, candidate := range successors {
			if p.height[candidate] == p.height[current]-1 {
				next = candidate
				break
			}
		}
		if next == "" {
			break
		}
		path = append(path, next)
		current = next
	}
	return path, nil
}

// Stats summarises the shape of a plan for reporting.
type Stats struct {
	Nodes        int     `json:"nodes"`
	Batches      int     `json:"batches"`
	Width        int     `json:"width"`
	CriticalPath int     `json:"critical_path"`
	AvgBatchSize float64 `json:"avg_batch_size"`
}

// Stats computes the summary metrics of the plan.
func (p *Plan) Stats() Stats {
	s := Stats{
		Nodes:        p.NodeCount(),
		Batches:      p.BatchCount(),
		Width:        p.Width(),
		CriticalPath: p.CriticalPathLength(),
	}
	if s.Batches > 0 {
		s.AvgBatchSize = float64(s.Nodes) / float64(s.Batches)
	}
	return s
}

// Slice returns the batches whose index falls inside [from, to).
func (p *Plan) Slice(from, to int) []Batch {
	if from < 0 {
		from = 0
	}
	if to > len(p.batches) {
		to = len(p.batches)
	}
	if from >= to {
		return nil
	}
	return p.Batches()[from:to]
}

// SortedNodes lists every planned node ordered by batch then by name.
func (p *Plan) SortedNodes() []string {
	out := make([]string, 0, len(p.batchOf))
	for name := range p.batchOf {
		out = append(out, name)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if p.batchOf[out[i]] != p.batchOf[out[j]] {
			return p.batchOf[out[i]] < p.batchOf[out[j]]
		}
		return out[i] < out[j]
	})
	return out
}
