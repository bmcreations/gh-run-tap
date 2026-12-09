package tapclient

import (
	"encoding/base64"
	"errors"
	"math"
	"testing"
	"time"
)

var t0 = time.Date(2020, 10, 5, 16, 0, 0, 0, time.UTC)

func runsFor(n int) []cursorRun {
	var rs []cursorRun
	for i := 1; i <= n; i++ {
		rs = append(rs, cursorRun{runID: int64(i), mark: runMark{attempt: 1, rank: 3}, updatedAt: t0.Add(time.Duration(i) * time.Second)})
	}
	return rs
}

func TestCursorRoundTrip(t *testing.T) {
	c := newCursor(runsFor(3), cursor{})
	s := c.encode()
	got, err := parseCursor(s)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.marks) != 3 || got.floor != nil || got.marks[2] != (runMark{attempt: 1, rank: 3}) {
		t.Fatalf("parsed %+v", got)
	}
	if got.isNew(2, runMark{attempt: 1, rank: 3}, t0) {
		t.Error("a named state at its mark is new")
	}
	if !got.isNew(2, runMark{attempt: 2, rank: 1}, t0) {
		t.Error("a re-run attempt is not new")
	}
	if !got.isNew(99, runMark{attempt: 1, rank: 1}, t0) {
		t.Error("an unnamed run is not new without a floor")
	}
}

// The worst case fits in 2 KiB: 64 runs with the largest ids and attempts
// and a floor.
func TestCursorSizeBound(t *testing.T) {
	c := cursor{marks: map[int64]runMark{}}
	for i := 0; i < CursorRuns; i++ {
		c.marks[math.MaxInt64-int64(i)] = runMark{attempt: math.MaxInt64, rank: 3}
	}
	f := time.Unix(1<<40, 0)
	c.floor = &f
	s := c.encode()
	if len(s) > CursorMaxLen {
		t.Fatalf("cursor is %d bytes", len(s))
	}
	if _, err := parseCursor(s); err != nil {
		t.Fatalf("worst case does not parse: %v", err)
	}
}

// With more than 64 runs the oldest drop out of the cursor and the floor
// covers them; a late event for an unnamed run newer than the floor is
// still new.
func TestCursorFloor(t *testing.T) {
	c := newCursor(runsFor(70), cursor{})
	if len(c.marks) != CursorRuns || c.floor == nil {
		t.Fatalf("cursor names %d runs, floor %v", len(c.marks), c.floor)
	}
	if _, ok := c.marks[1]; ok {
		t.Error("the oldest run is named")
	}
	if c.isNew(1, runMark{attempt: 1, rank: 3}, t0.Add(time.Second)) {
		t.Error("a dropped run at its old updated_at is new")
	}
	if !c.isNew(500, runMark{attempt: 1, rank: 1}, t0.Add(time.Hour)) {
		t.Error("a late unnamed run is not new")
	}
	// The floor never moves back.
	back := newCursor(runsFor(66), c)
	if back.floor.Before(*c.floor) {
		t.Errorf("floor moved back from %v to %v", c.floor, back.floor)
	}
}

func TestCursorRejects(t *testing.T) {
	enc := func(b ...byte) string { return cursorPrefix + base64.RawURLEncoding.EncodeToString(b) }
	good := newCursor(runsFor(2), cursor{}).encode()
	for name, s := range map[string]string{
		"prefix":         "v2." + good[3:],
		"padding":        good + "=",
		"bad alphabet":   "v1.+/+/",
		"empty body":     "v1.",
		"unsorted ids":   enc(2, 5, 1, 3, 4, 1, 3, 0),
		"duplicate ids":  enc(2, 4, 1, 3, 4, 1, 3, 0),
		"zero id":        enc(1, 0, 1, 3, 0),
		"zero attempt":   enc(1, 4, 0, 3, 0),
		"rank 0":         enc(1, 4, 1, 0, 0),
		"rank 4":         enc(1, 4, 1, 4, 0),
		"flag 2":         enc(0, 2),
		"trailing bytes": enc(0, 0, 0),
		"too many runs":  enc(65),
		"truncated":      enc(1, 4),
	} {
		if _, err := parseCursor(s); !errors.Is(err, ErrBadCursor) {
			t.Errorf("%s: parseCursor(%q) = %v", name, s, err)
		}
	}
	if c, err := parseCursor(""); err != nil || len(c.marks) != 0 || c.floor != nil {
		t.Errorf("empty cursor = %+v, %v", c, err)
	}
}
