package expr

import (
	"fmt"
	"sort"
)

// Env resolves variable names to string values.
type Env interface {
	Lookup(name string) (string, bool)
}

// MapEnv is a plain map based Env.
type MapEnv map[string]string

// Lookup implements Env.
func (m MapEnv) Lookup(name string) (string, bool) {
	value, ok := m[name]
	return value, ok
}

// Keys lists the variable names of the environment in sorted order.
func (m MapEnv) Keys() []string {
	out := make([]string, 0, len(m))
	for key := range m {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

// UnknownVariableError reports a reference to a variable the
// environment does not define.
type UnknownVariableError struct {
	Name string
}

func (e *UnknownVariableError) Error() string {
	return fmt.Sprintf("expr: unknown variable %q", e.Name)
}

// Eval parses and evaluates src against env. An empty or whitespace
// only expression evaluates to true, which makes the `when` field
// optional.
func Eval(src string, env Env) (bool, error) {
	if isBlank(src) {
		return true, nil
	}
	node, err := Parse(src)
	if err != nil {
		return false, err
	}
	return EvalNode(node, env)
}

// EvalNode evaluates an already parsed expression tree.
func EvalNode(node Node, env Env) (bool, error) {
	value, err := evalValue(node, env)
	if err != nil {
		return false, err
	}
	return truthy(value), nil
}

// EngineNamespaces lists the variable namespaces the execution engine
// injects into condition environments itself. A namespace is the prefix
// up to and including the first dot. Variables in these namespaces are
// available to conditions at runtime but are not something a caller can
// or should supply, so they must not appear in any external enumeration
// of the variables a workflow's conditions require.
//
//   - state.<task>: the lifecycle state of a task in the run
//   - run.*:       run metadata such as run.id and run.workflow
//   - output.<task>: the output produced by a finished task
var EngineNamespaces = map[string]bool{
	"state":  true,
	"run":    true,
	"output": true,
}

// IsEngineInjected reports whether name belongs to a namespace the
// execution engine injects automatically (see EngineNamespaces). Such
// variables are visible to conditions at runtime but are not supplied by
// the caller.
func IsEngineInjected(name string) bool {
	for i := 0; i < len(name); i++ {
		if name[i] == '.' {
			return EngineNamespaces[name[:i]]
		}
	}
	return false
}

// Variables lists the distinct variable names referenced by src.
func Variables(src string) ([]string, error) {
	if isBlank(src) {
		return nil, nil
	}
	node, err := Parse(src)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool)
	var out []string
	var walk func(Node)
	walk = func(n Node) {
		switch typed := n.(type) {
		case *Ident:
			if seen[typed.Name] {
				return
			}
			seen[typed.Name] = true
			out = append(out, typed.Name)
		case *Not:
			walk(typed.Operand)
		case *Binary:
			walk(typed.Left)
			walk(typed.Right)
		}
	}
	walk(node)
	sort.Strings(out)
	return out, nil
}

// ExternalVariables lists the distinct variable names referenced by src
// that a caller must supply. It drops names the execution engine injects
// automatically (see IsEngineInjected), so the result contains only
// variables the caller is responsible for providing. It returns nil when
// nothing is left, matching the empty-is-nil convention of Variables.
func ExternalVariables(src string) ([]string, error) {
	names, err := Variables(src)
	if err != nil {
		return nil, err
	}
	out := names[:0]
	for _, name := range names {
		if IsEngineInjected(name) {
			continue
		}
		out = append(out, name)
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out[:len(out):len(out)], nil
}

// Check reports whether src is syntactically valid.
func Check(src string) error {
	if isBlank(src) {
		return nil
	}
	_, err := Parse(src)
	return err
}

func evalValue(node Node, env Env) (string, error) {
	switch typed := node.(type) {
	case *Literal:
		return typed.Value, nil
	case *Ident:
		if env == nil {
			return "", &UnknownVariableError{Name: typed.Name}
		}
		value, ok := env.Lookup(typed.Name)
		if !ok {
			return "", &UnknownVariableError{Name: typed.Name}
		}
		return value, nil
	case *Not:
		inner, err := evalValue(typed.Operand, env)
		if err != nil {
			return "", err
		}
		return boolText(!truthy(inner)), nil
	case *Binary:
		return evalBinary(typed, env)
	default:
		return "", fmt.Errorf("expr: unsupported node %T", node)
	}
}

func evalBinary(node *Binary, env Env) (string, error) {
	switch node.Op {
	case OpAnd:
		left, err := evalValue(node.Left, env)
		if err != nil {
			return "", err
		}
		if !truthy(left) {
			return boolText(false), nil
		}
		right, err := evalValue(node.Right, env)
		if err != nil {
			return "", err
		}
		return boolText(truthy(right)), nil
	case OpOr:
		left, err := evalValue(node.Left, env)
		if err != nil {
			return "", err
		}
		if truthy(left) {
			return boolText(true), nil
		}
		right, err := evalValue(node.Right, env)
		if err != nil {
			return "", err
		}
		return boolText(truthy(right)), nil
	case OpEqual, OpNotEqual:
		left, err := evalValue(node.Left, env)
		if err != nil {
			return "", err
		}
		right, err := evalValue(node.Right, env)
		if err != nil {
			return "", err
		}
		equal := left == right
		if node.Op == OpNotEqual {
			equal = !equal
		}
		return boolText(equal), nil
	default:
		return "", fmt.Errorf("expr: unsupported operator %q", node.Op)
	}
}

// truthy defines the conversion from a string value to a boolean: the
// empty string, "false" and "0" are false, everything else is true.
func truthy(value string) bool {
	switch value {
	case "", "false", "0":
		return false
	default:
		return true
	}
}

func boolText(v bool) string {
	if v {
		return "true"
	}
	return "false"
}

func isBlank(src string) bool {
	for i := 0; i < len(src); i++ {
		switch src[i] {
		case ' ', '\t', '\n', '\r':
		default:
			return false
		}
	}
	return true
}
