// Package idgen produces stable, human readable identifiers made of a
// prefix, a monotonic sequence number and a short content hash.
package idgen

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
)

// ErrEmptyPrefix is returned when a generator is built without a prefix.
var ErrEmptyPrefix = errors.New("idgen: prefix must not be empty")

// ErrMalformedID is returned when an identifier cannot be parsed.
var ErrMalformedID = errors.New("idgen: malformed identifier")

const (
	// hashWidth is the number of hex digits kept from the short hash.
	hashWidth = 6
	// seqWidth is the zero padded width of the sequence number.
	seqWidth = 5
)

// Generator hands out identifiers sharing a common prefix and salt.
type Generator struct {
	mu     sync.Mutex
	prefix string
	salt   string
	seq    uint64
}

// New returns a Generator using prefix and salt. The salt only changes
// the short hash, never the ordering of the sequence numbers.
func New(prefix, salt string) (*Generator, error) {
	clean := strings.TrimSpace(prefix)
	if clean == "" {
		return nil, ErrEmptyPrefix
	}
	return &Generator{prefix: clean, salt: salt}, nil
}

// MustNew is New but panics on an invalid prefix. It is meant for
// package level initialisation with a constant prefix.
func MustNew(prefix, salt string) *Generator {
	g, err := New(prefix, salt)
	if err != nil {
		panic(err)
	}
	return g
}

// Prefix reports the prefix every identifier carries.
func (g *Generator) Prefix() string { return g.prefix }

// Count reports how many identifiers have been issued so far.
func (g *Generator) Count() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.seq
}

// Next issues the next identifier in the sequence.
func (g *Generator) Next() string {
	g.mu.Lock()
	g.seq++
	seq := g.seq
	g.mu.Unlock()
	return g.format(seq, "")
}

// NextFor issues an identifier whose hash also folds in the given
// discriminator, which keeps ids of sibling objects visually distinct.
func (g *Generator) NextFor(discriminator string) string {
	g.mu.Lock()
	g.seq++
	seq := g.seq
	g.mu.Unlock()
	return g.format(seq, discriminator)
}

// Reset rewinds the sequence counter to zero.
func (g *Generator) Reset() {
	g.mu.Lock()
	g.seq = 0
	g.mu.Unlock()
}

func (g *Generator) format(seq uint64, discriminator string) string {
	body := fmt.Sprintf("%s-%0*d", g.prefix, seqWidth, seq)
	sum := ShortHash(g.salt + "|" + body + "|" + discriminator)
	return body + "-" + sum
}

// ShortHash returns a lowercase hex FNV-1a digest truncated to
// hashWidth characters.
func ShortHash(value string) string {
	const (
		offset64 = uint64(14695981039346656037)
		prime64  = uint64(1099511628211)
	)
	h := offset64
	for i := 0; i < len(value); i++ {
		h ^= uint64(value[i])
		h *= prime64
	}
	full := strconv.FormatUint(h, 16)
	for len(full) < hashWidth {
		full = "0" + full
	}
	return full[len(full)-hashWidth:]
}

// ID is a parsed identifier.
type ID struct {
	Prefix string
	Seq    uint64
	Hash   string
}

// String renders the identifier back into its canonical text form.
func (id ID) String() string {
	return fmt.Sprintf("%s-%0*d-%s", id.Prefix, seqWidth, id.Seq, id.Hash)
}

// Parse splits an identifier into its three components.
func Parse(raw string) (ID, error) {
	parts := strings.Split(raw, "-")
	if len(parts) < 3 {
		return ID{}, ErrMalformedID
	}
	hash := parts[len(parts)-1]
	seqText := parts[len(parts)-2]
	prefix := strings.Join(parts[:len(parts)-2], "-")
	if prefix == "" || len(hash) != hashWidth {
		return ID{}, ErrMalformedID
	}
	if !isHex(hash) {
		return ID{}, ErrMalformedID
	}
	seq, err := strconv.ParseUint(seqText, 10, 64)
	if err != nil {
		return ID{}, ErrMalformedID
	}
	return ID{Prefix: prefix, Seq: seq, Hash: hash}, nil
}

// HasPrefix reports whether raw parses and carries the given prefix.
func HasPrefix(raw, prefix string) bool {
	id, err := Parse(raw)
	if err != nil {
		return false
	}
	return id.Prefix == prefix
}

func isHex(v string) bool {
	for i := 0; i < len(v); i++ {
		c := v[i]
		switch {
		case c >= '0' && c <= '9':
		case c >= 'a' && c <= 'f':
		default:
			return false
		}
	}
	return len(v) > 0
}
