package expr

import "fmt"

// Node is a parsed expression tree node.
type Node interface {
	// String renders the node back into canonical source form.
	String() string
}

// Ident is a variable reference.
type Ident struct {
	Name string
}

func (n *Ident) String() string { return n.Name }

// Literal is a quoted string or a boolean keyword.
type Literal struct {
	Value string
	Bool  bool
	IsRaw bool
}

func (n *Literal) String() string {
	if n.IsRaw {
		if n.Bool {
			return "true"
		}
		return "false"
	}
	return fmt.Sprintf("%q", n.Value)
}

// Not is a logical negation.
type Not struct {
	Operand Node
}

func (n *Not) String() string { return "!" + n.Operand.String() }

// BinaryOp enumerates the binary operators of the language.
type BinaryOp string

// The supported binary operators.
const (
	OpAnd      BinaryOp = "&&"
	OpOr       BinaryOp = "||"
	OpEqual    BinaryOp = "=="
	OpNotEqual BinaryOp = "!="
)

// Binary combines two operands with an operator.
type Binary struct {
	Op    BinaryOp
	Left  Node
	Right Node
}

func (n *Binary) String() string {
	return "(" + n.Left.String() + " " + string(n.Op) + " " + n.Right.String() + ")"
}

type parser struct {
	tokens []token
	pos    int
}

// Parse converts source text into an expression tree.
func Parse(src string) (Node, error) {
	tokens, err := lex(src)
	if err != nil {
		return nil, err
	}
	p := &parser{tokens: tokens}
	node, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	if p.peek().kind != tokenEOF {
		return nil, &SyntaxError{
			Pos:     p.peek().pos,
			Message: fmt.Sprintf("unexpected %s", p.peek().kind),
		}
	}
	return node, nil
}

func (p *parser) peek() token { return p.tokens[p.pos] }

func (p *parser) next() token {
	tok := p.tokens[p.pos]
	if tok.kind != tokenEOF {
		p.pos++
	}
	return tok
}

func (p *parser) parseOr() (Node, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == tokenOr {
		p.next()
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = &Binary{Op: OpOr, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseAnd() (Node, error) {
	left, err := p.parseComparison()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == tokenAnd {
		p.next()
		right, err := p.parseComparison()
		if err != nil {
			return nil, err
		}
		left = &Binary{Op: OpAnd, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseComparison() (Node, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	kind := p.peek().kind
	if kind != tokenEqual && kind != tokenNotEqual {
		return left, nil
	}
	p.next()
	right, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	op := OpEqual
	if kind == tokenNotEqual {
		op = OpNotEqual
	}
	return &Binary{Op: op, Left: left, Right: right}, nil
}

func (p *parser) parseUnary() (Node, error) {
	if p.peek().kind == tokenNot {
		p.next()
		operand, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return &Not{Operand: operand}, nil
	}
	return p.parsePrimary()
}

func (p *parser) parsePrimary() (Node, error) {
	tok := p.peek()
	switch tok.kind {
	case tokenLParen:
		p.next()
		inner, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		if p.peek().kind != tokenRParen {
			return nil, &SyntaxError{Pos: p.peek().pos, Message: "missing closing parenthesis"}
		}
		p.next()
		return inner, nil
	case tokenString:
		p.next()
		return &Literal{Value: tok.text}, nil
	case tokenIdent:
		p.next()
		switch tok.text {
		case "true":
			return &Literal{Value: "true", Bool: true, IsRaw: true}, nil
		case "false":
			return &Literal{Value: "false", Bool: false, IsRaw: true}, nil
		}
		return &Ident{Name: tok.text}, nil
	default:
		return nil, &SyntaxError{
			Pos:     tok.pos,
			Message: fmt.Sprintf("unexpected %s", tok.kind),
		}
	}
}
