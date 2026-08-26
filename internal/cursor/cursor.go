// Package cursor implements the opaque pagination cursors used by the
// HTTP API. A cursor carries an offset, a page size and a checksum so
// that tampered or truncated values are rejected instead of silently
// paging from the wrong position.
package cursor

import (
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// Version is the cursor format tag stored in every encoded value.
const Version = "v1"

// MaxLimit is the largest page size a cursor may request.
const MaxLimit = 500

// DefaultLimit is used when a request does not specify a page size.
const DefaultLimit = 50

// ErrEmpty is returned when decoding an empty string.
var ErrEmpty = errors.New("cursor: empty cursor")

// ErrChecksum is returned when the checksum does not match the payload.
var ErrChecksum = errors.New("cursor: checksum mismatch")

// FormatError reports a structurally invalid cursor.
type FormatError struct {
	Reason string
}

func (e *FormatError) Error() string {
	return fmt.Sprintf("cursor: malformed cursor: %s", e.Reason)
}

// RangeError reports an out of range offset or limit.
type RangeError struct {
	Field string
	Value int
}

func (e *RangeError) Error() string {
	return fmt.Sprintf("cursor: %s out of range: %d", e.Field, e.Value)
}

// Cursor is a decoded pagination position.
type Cursor struct {
	Offset int
	Limit  int
}

// New builds a validated cursor.
func New(offset, limit int) (Cursor, error) {
	c := Cursor{Offset: offset, Limit: limit}
	if err := c.Validate(); err != nil {
		return Cursor{}, err
	}
	return c, nil
}

// First returns the cursor pointing at the first page.
func First(limit int) (Cursor, error) { return New(0, limit) }

// Validate checks that the cursor fields are inside their bounds.
func (c Cursor) Validate() error {
	if c.Offset < 0 {
		return &RangeError{Field: "offset", Value: c.Offset}
	}
	if c.Limit <= 0 || c.Limit > MaxLimit {
		return &RangeError{Field: "limit", Value: c.Limit}
	}
	return nil
}

// Next returns the cursor for the page following a result of size
// returned rows. It reports false when the page was the last one.
//
// The cursor advances by the number of rows actually returned, not by
// the page size, so that a "short page" (one that returned fewer rows
// than limit, for instance because the underlying source was filtered
// or truncated) does not skip past unvisited rows. A short page is not
// necessarily the end: as long as offset+returned is still below total
// there are more rows to visit, so the next cursor is returned. The
// walk stops only when the offset has reached the total, or when the
// page returned nothing at all.
func (c Cursor) Next(returned, total int) (Cursor, bool) {
	if returned <= 0 {
		return Cursor{}, false
	}
	offset := c.Offset + returned
	if offset >= total {
		return Cursor{}, false
	}
	return Cursor{Offset: offset, Limit: c.Limit}, true
}
// Window clamps the cursor against a collection of the given length and
// returns the half open range [from, to).
func (c Cursor) Window(length int) (int, int) {
	if length <= 0 || c.Offset >= length {
		return 0, 0
	}
	from := c.Offset
	if from < 0 {
		from = 0
	}
	to := from + c.Limit
	if to > length {
		to = length
	}
	return from, to
}

// String renders the cursor in its opaque encoded form.
func (c Cursor) String() string {
	encoded, err := Encode(c)
	if err != nil {
		return ""
	}
	return encoded
}

// Encode serialises a cursor into an opaque base64 token.
func Encode(c Cursor) (string, error) {
	if err := c.Validate(); err != nil {
		return "", err
	}
	payload := fmt.Sprintf("%s:%d:%d", Version, c.Offset, c.Limit)
	token := payload + ":" + checksum(payload)
	return base64.RawURLEncoding.EncodeToString([]byte(token)), nil
}

// Decode parses an opaque token back into a cursor.
func Decode(token string) (Cursor, error) {
	if token == "" {
		return Cursor{}, ErrEmpty
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return Cursor{}, &FormatError{Reason: "invalid base64"}
	}
	parts := strings.Split(string(raw), ":")
	if len(parts) != 4 {
		return Cursor{}, &FormatError{Reason: "expected 4 fields"}
	}
	if parts[0] != Version {
		return Cursor{}, &FormatError{Reason: "unsupported version " + parts[0]}
	}
	offset, err := strconv.Atoi(parts[1])
	if err != nil {
		return Cursor{}, &FormatError{Reason: "offset is not a number"}
	}
	limit, err := strconv.Atoi(parts[2])
	if err != nil {
		return Cursor{}, &FormatError{Reason: "limit is not a number"}
	}
	payload := strings.Join(parts[:3], ":")
	if checksum(payload) != parts[3] {
		return Cursor{}, ErrChecksum
	}
	c := Cursor{Offset: offset, Limit: limit}
	if err := c.Validate(); err != nil {
		return Cursor{}, err
	}
	return c, nil
}

// Parse resolves a cursor from a token, falling back to the first page
// with the given default limit when the token is empty.
func Parse(token string, fallbackLimit int) (Cursor, error) {
	if token == "" {
		if fallbackLimit <= 0 {
			fallbackLimit = DefaultLimit
		}
		if fallbackLimit > MaxLimit {
			fallbackLimit = MaxLimit
		}
		return First(fallbackLimit)
	}
	return Decode(token)
}

// checksum computes a short FNV-1a digest of the payload.
func checksum(payload string) string {
	const (
		offset32 = uint32(2166136261)
		prime32  = uint32(16777619)
	)
	h := offset32
	for i := 0; i < len(payload); i++ {
		h ^= uint32(payload[i])
		h *= prime32
	}
	return strconv.FormatUint(uint64(h), 16)
}
