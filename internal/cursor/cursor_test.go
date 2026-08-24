package cursor

import (
	"encoding/base64"
	"errors"
	"strings"
	"testing"
)

func TestRoundTrip(t *testing.T) {
	original, err := New(40, 25)
	if err != nil {
		t.Fatalf("New error: %v", err)
	}
	token, err := Encode(original)
	if err != nil {
		t.Fatalf("Encode error: %v", err)
	}
	if token == "" {
		t.Fatalf("Encode produced an empty token")
	}
	decoded, err := Decode(token)
	if err != nil {
		t.Fatalf("Decode error: %v", err)
	}
	if decoded != original {
		t.Fatalf("Decode() = %+v, want %+v", decoded, original)
	}
	if original.String() != token {
		t.Fatalf("String() = %q, want %q", original.String(), token)
	}
}

func TestValidate(t *testing.T) {
	var rangeErr *RangeError
	if _, err := New(-1, 10); !errors.As(err, &rangeErr) || rangeErr.Field != "offset" {
		t.Fatalf("negative offset error = %v", err)
	}
	if _, err := New(0, 0); !errors.As(err, &rangeErr) || rangeErr.Field != "limit" {
		t.Fatalf("zero limit error = %v", err)
	}
	if _, err := New(0, MaxLimit+1); err == nil {
		t.Fatalf("oversized limit accepted")
	}
	if _, err := First(10); err != nil {
		t.Fatalf("First error: %v", err)
	}
}

func TestDecodeRejectsGarbage(t *testing.T) {
	if _, err := Decode(""); !errors.Is(err, ErrEmpty) {
		t.Fatalf("Decode(\"\") error = %v", err)
	}
	if _, err := Decode("!!!not base64!!!"); err == nil {
		t.Fatalf("Decode accepted invalid base64")
	}
	var format *FormatError
	if _, err := Decode(encode("v1:1:2")); !errors.As(err, &format) {
		t.Fatalf("short payload error = %v", err)
	}
	if _, err := Decode(encode("v9:1:2:abc")); !errors.As(err, &format) {
		t.Fatalf("bad version error = %v", err)
	}
	if _, err := Decode(encode("v1:x:2:abc")); !errors.As(err, &format) {
		t.Fatalf("bad offset error = %v", err)
	}
	if _, err := Decode(encode("v1:1:x:abc")); !errors.As(err, &format) {
		t.Fatalf("bad limit error = %v", err)
	}
}

func TestDecodeDetectsTampering(t *testing.T) {
	token, err := Encode(Cursor{Offset: 10, Limit: 10})
	if err != nil {
		t.Fatalf("Encode error: %v", err)
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		t.Fatalf("decode error: %v", err)
	}
	parts := strings.Split(string(raw), ":")
	parts[1] = "999"
	if _, err := Decode(encode(strings.Join(parts, ":"))); !errors.Is(err, ErrChecksum) {
		t.Fatalf("tampered cursor error = %v", err)
	}
}

func TestDecodeRejectsOutOfRangePayload(t *testing.T) {
	payload := "v1:0:100000"
	token := encode(payload + ":" + checksum(payload))
	if _, err := Decode(token); err == nil {
		t.Fatalf("Decode accepted an out of range limit")
	}
}

func TestParseFallsBackToFirstPage(t *testing.T) {
	c, err := Parse("", 0)
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	if c.Offset != 0 || c.Limit != DefaultLimit {
		t.Fatalf("Parse(\"\") = %+v", c)
	}
	if c, err = Parse("", MaxLimit*2); err != nil || c.Limit != MaxLimit {
		t.Fatalf("Parse clamped wrong: %+v %v", c, err)
	}
	token, _ := Encode(Cursor{Offset: 5, Limit: 5})
	if c, err = Parse(token, 10); err != nil || c.Offset != 5 {
		t.Fatalf("Parse(token) = %+v, %v", c, err)
	}
}

func TestWindow(t *testing.T) {
	c := Cursor{Offset: 2, Limit: 3}
	from, to := c.Window(10)
	if from != 2 || to != 5 {
		t.Fatalf("Window(10) = %d, %d", from, to)
	}
	if from, to = c.Window(4); from != 2 || to != 4 {
		t.Fatalf("Window(4) = %d, %d", from, to)
	}
	if from, to = c.Window(1); from != 0 || to != 0 {
		t.Fatalf("Window(1) = %d, %d", from, to)
	}
	if from, to = c.Window(0); from != 0 || to != 0 {
		t.Fatalf("Window(0) = %d, %d", from, to)
	}
	if from, to = (Cursor{Offset: -3, Limit: 2}).Window(5); from != 0 || to != 2 {
		t.Fatalf("Window with a negative offset = %d, %d", from, to)
	}
}

func TestNext(t *testing.T) {
	c := Cursor{Offset: 0, Limit: 2}
	next, ok := c.Next(2, 5)
	if !ok || next.Offset != 2 || next.Limit != 2 {
		t.Fatalf("Next() = %+v, %v", next, ok)
	}
	if _, ok := c.Next(2, 2); ok {
		t.Fatalf("Next reported another page at the end")
	}
	if _, ok := c.Next(0, 5); ok {
		t.Fatalf("Next reported another page for an empty result")
	}
}

func TestNextAdvancesByReturnedNotByLimit(t *testing.T) {
	// A short page returned fewer rows than limit. The next cursor must
	// resume at offset+returned, not at offset+limit, otherwise the rows
	// in between are skipped.
	c := Cursor{Offset: 0, Limit: 5}
	next, ok := c.Next(3, 7)
	if !ok || next.Offset != 3 || next.Limit != 5 {
		t.Fatalf("Next(3,7) = %+v, %v; want offset 3", next, ok)
	}

	// A short page that is not yet the end must still advertise a next
	// page: 3 of 4 rows returned leaves one row to visit.
	short := Cursor{Offset: 0, Limit: 5}
	if next, ok := short.Next(3, 4); !ok || next.Offset != 3 {
		t.Fatalf("Next(3,4) = %+v, %v; want offset 3, ok", next, ok)
	}

	// Reaching the total stops the walk.
	end := Cursor{Offset: 3, Limit: 5}
	if _, ok := end.Next(1, 4); ok {
		t.Fatalf("Next at the end still advertised another page")
	}
}

// TestShortPageWalkVisitsEveryRecordOnce drives a full forward walk where
// the first page is short (returns fewer rows than limit). It asserts
// that every record is visited exactly once, covering both the skip and
// the early-stop faces of the offset cursor bug.
func TestShortPageWalkVisitsEveryRecordOnce(t *testing.T) {
	const total = 7
	c, err := First(5)
	if err != nil {
		t.Fatalf("First error: %v", err)
	}

	visited := make(map[int]int)
	var order []int
	for {
		from, to := c.Window(total)
		returned := to - from
		// Simulate a short first page: only 3 of the 5 possible rows
		// were actually returned by the source.
		if c.Offset == 0 && returned > 3 {
			returned = 3
		}
		for i := 0; i < returned; i++ {
			visited[from+i]++
			order = append(order, from+i)
		}
		next, ok := c.Next(returned, total)
		if !ok {
			break
		}
		c = next
	}

	if len(order) != total {
		t.Fatalf("walk visited %d records, want %d (%v)", len(order), total, order)
	}
	for i := 0; i < total; i++ {
		if visited[i] != 1 {
			t.Errorf("record %d visited %d times (order=%v)", i, visited[i], order)
		}
	}
	want := []int{0, 1, 2, 3, 4, 5, 6}
	if len(order) != len(want) {
		t.Fatalf("order length = %d, want %d", len(order), len(want))
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order = %v, want %v", order, want)
		}
	}
}

func TestInvalidCursorStringIsEmpty(t *testing.T) {
	if got := (Cursor{Offset: -1, Limit: 0}).String(); got != "" {
		t.Fatalf("String() = %q, want empty", got)
	}
}

func encode(payload string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(payload))
}
