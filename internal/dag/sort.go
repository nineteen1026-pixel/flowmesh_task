package dag

// colour values used by the depth first cycle search.
const (
	white = 0
	grey  = 1
	black = 2
)

// FindCycle returns the first cycle reachable from the graph roots, or
// nil when the graph is acyclic. The returned path repeats its first
// element at the end so that the loop is explicit.
func (g *Graph) FindCycle() []string {
	colour := make(map[string]int, len(g.names))
	var stack []string
	var found []string

	var visit func(node string) bool
	visit = func(node string) bool {
		colour[node] = grey
		stack = append(stack, node)
		for _, next := range g.sorted(g.outgoing[node]) {
			switch colour[next] {
			case white:
				if visit(next) {
					return true
				}
			case grey:
				found = extractCycle(stack, next)
				return true
			}
		}
		stack = stack[:len(stack)-1]
		colour[node] = black
		return false
	}

	for _, node := range g.names {
		if colour[node] != white {
			continue
		}
		if visit(node) {
			return found
		}
	}
	return nil
}

// Acyclic reports whether the graph contains no cycle.
func (g *Graph) Acyclic() bool { return g.FindCycle() == nil }

// Validate returns a *CycleError when the graph is cyclic.
func (g *Graph) Validate() error {
	if cycle := g.FindCycle(); cycle != nil {
		return &CycleError{Path: cycle}
	}
	return nil
}

// TopoSort returns a topological ordering computed with Kahn's
// algorithm. Ties are broken by insertion order, which makes the result
// reproducible. A cyclic graph yields a *CycleError.
func (g *Graph) TopoSort() ([]string, error) {
	indeg := make(map[string]int, len(g.names))
	for _, name := range g.names {
		indeg[name] = len(g.incoming[name])
	}

	ready := make([]string, 0, len(g.names))
	for _, name := range g.names {
		if indeg[name] == 0 {
			ready = append(ready, name)
		}
	}

	order := make([]string, 0, len(g.names))
	for len(ready) > 0 {
		node := ready[0]
		ready = ready[1:]
		order = append(order, node)
		for _, next := range g.sorted(g.outgoing[node]) {
			indeg[next]--
			if indeg[next] == 0 {
				ready = insertOrdered(g, ready, next)
			}
		}
	}

	if len(order) != len(g.names) {
		if cycle := g.FindCycle(); cycle != nil {
			return nil, &CycleError{Path: cycle}
		}
		return nil, &CycleError{Path: remaining(g, order)}
	}
	return order, nil
}

// Levels groups nodes into dependency levels: level 0 holds the roots,
// level n holds nodes whose deepest dependency sits at level n-1.
func (g *Graph) Levels() ([][]string, error) {
	order, err := g.TopoSort()
	if err != nil {
		return nil, err
	}
	depth := make(map[string]int, len(order))
	maxDepth := -1
	for _, node := range order {
		best := 0
		for _, prev := range g.incoming[node] {
			if depth[prev]+1 > best {
				best = depth[prev] + 1
			}
		}
		depth[node] = best
		if best > maxDepth {
			maxDepth = best
		}
	}
	levels := make([][]string, maxDepth+1)
	for _, node := range g.names {
		if _, ok := depth[node]; !ok {
			continue
		}
		levels[depth[node]] = append(levels[depth[node]], node)
	}
	return levels, nil
}

// Ancestors returns every node that name transitively depends on.
func (g *Graph) Ancestors(name string) ([]string, error) {
	return g.reach(name, g.incoming)
}

// Descendants returns every node that transitively depends on name.
func (g *Graph) Descendants(name string) ([]string, error) {
	return g.reach(name, g.outgoing)
}

func (g *Graph) reach(name string, adj map[string][]string) ([]string, error) {
	if !g.Has(name) {
		return nil, &MissingNodeError{Name: name}
	}
	seen := map[string]bool{name: true}
	queue := []string{name}
	var out []string
	for len(queue) > 0 {
		node := queue[0]
		queue = queue[1:]
		for _, next := range g.sorted(adj[node]) {
			if seen[next] {
				continue
			}
			seen[next] = true
			out = append(out, next)
			queue = append(queue, next)
		}
	}
	return g.sorted(out), nil
}

func insertOrdered(g *Graph, queue []string, node string) []string {
	pos := len(queue)
	for i, existing := range queue {
		if g.index[node] < g.index[existing] {
			pos = i
			break
		}
	}
	queue = append(queue, "")
	copy(queue[pos+1:], queue[pos:])
	queue[pos] = node
	return queue
}

func extractCycle(stack []string, start string) []string {
	for i, node := range stack {
		if node == start {
			cycle := make([]string, 0, len(stack)-i+1)
			cycle = append(cycle, stack[i:]...)
			cycle = append(cycle, start)
			return cycle
		}
	}
	return append(append([]string{}, stack...), start)
}

func remaining(g *Graph, order []string) []string {
	done := make(map[string]bool, len(order))
	for _, node := range order {
		done[node] = true
	}
	var out []string
	for _, name := range g.names {
		if !done[name] {
			out = append(out, name)
		}
	}
	return out
}
