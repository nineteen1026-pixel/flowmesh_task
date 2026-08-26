// Package expr implements the tiny boolean expression language used by
// the `when` field of a task. It supports identifiers, string and
// boolean literals, equality, negation, conjunction, disjunction and
// parentheses, with a hand written lexer and recursive descent parser.
package expr

import (
	"fmt"
	"strings"
)

// tokenKind enumerates the lexical classes of the language.
type tokenKind int

const (
	tokenEOF tokenKind = iota
	tokenIdent
	tokenString
	tokenEqual
	tokenNotEqual
	tokenAnd
	tokenOr
	tokenNot
	tokenLParen
	tokenRParen
)

func (k tokenKind) String() string {
	switch k {
	case tokenEOF:
		return "end of input"
	case tokenIdent:
		return "identifier"
	case tokenString:
		return "string"
	case tokenEqual:
		return "=="
	case tokenNotEqual:
		return "!="
	case tokenAnd:
		return "&&"
	case tokenOr:
		return "||"
	case tokenNot:
		return "!"
	case tokenLParen:
		return "("
	case tokenRParen:
		return ")"
	default:
		return "unknown"
	}
}

// token is one lexical unit together with its offset in the source.
type token struct {
	kind tokenKind
	text string
	pos  int
}

// SyntaxError reports a problem found while lexing or parsing.
type SyntaxError struct {
	Pos     int
	Message string
}

func (e *SyntaxError) Error() string {
	return fmt.Sprintf("expr: %s at offset %d", e.Message, e.Pos)
}

// lex converts source text into a token slice.
func lex(src string) ([]token, error) {
	var tokens []token
	i := 0
	for i < len(src) {
		c := src[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c == '(':
			tokens = append(tokens, token{kind: tokenLParen, text: "(", pos: i})
			i++
		case c == ')':
			tokens = append(tokens, token{kind: tokenRParen, text: ")", pos: i})
			i++
		case c == '=':
			if i+1 < len(src) && src[i+1] == '=' {
				tokens = append(tokens, token{kind: tokenEqual, text: "==", pos: i})
				i += 2
				continue
			}
			return nil, &SyntaxError{Pos: i, Message: "expected '=='"}
		case c == '!':
			if i+1 < len(src) && src[i+1] == '=' {
				tokens = append(tokens, token{kind: tokenNotEqual, text: "!=", pos: i})
				i += 2
				continue
			}
			tokens = append(tokens, token{kind: tokenNot, text: "!", pos: i})
			i++
		case c == '&':
			if i+1 < len(src) && src[i+1] == '&' {
				tokens = append(tokens, token{kind: tokenAnd, text: "&&", pos: i})
				i += 2
				continue
			}
			return nil, &SyntaxError{Pos: i, Message: "expected '&&'"}
		case c == '|':
			if i+1 < len(src) && src[i+1] == '|' {
				tokens = append(tokens, token{kind: tokenOr, text: "||", pos: i})
				i += 2
				continue
			}
			return nil, &SyntaxError{Pos: i, Message: "expected '||'"}
		case c == '"' || c == '\'':
			text, width, err := lexString(src, i)
			if err != nil {
				return nil, err
			}
			tokens = append(tokens, token{kind: tokenString, text: text, pos: i})
			i += width
		case isIdentStart(c):
			start := i
			for i < len(src) && isIdentPart(src[i]) {
				i++
			}
			tokens = append(tokens, token{kind: tokenIdent, text: src[start:i], pos: start})
		default:
			return nil, &SyntaxError{Pos: i, Message: fmt.Sprintf("unexpected character %q", string(c))}
		}
	}
	tokens = append(tokens, token{kind: tokenEOF, pos: len(src)})
	return tokens, nil
}

// lexString reads a quoted literal starting at index start and reports
// the unquoted text plus the number of bytes consumed.
func lexString(src string, start int) (string, int, error) {
	quote := src[start]
	var b strings.Builder
	i := start + 1
	for i < len(src) {
		c := src[i]
		if c == '\\' && i+1 < len(src) {
			b.WriteByte(src[i+1])
			i += 2
			continue
		}
		if c == quote {
			return b.String(), i - start + 1, nil
		}
		b.WriteByte(c)
		i++
	}
	return "", 0, &SyntaxError{Pos: start, Message: "unterminated string literal"}
}

func isIdentStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isIdentPart(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9') || c == '.' || c == '-'
}
