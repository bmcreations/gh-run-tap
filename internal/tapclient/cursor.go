package tapclient

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"math"
	"sort"
	"strings"
	"time"
)

// Cursor bounds (Slice 2 spec sections 5.1 and 10).
const (
	CursorRuns   = 64
	CursorMaxLen = 2048
	cursorPrefix = "v1."
)

// ErrBadCursor is returned for an after value that does not parse. It is a
// usage error.
var ErrBadCursor = errors.New("after is not a cursor from an earlier wait result")

// cursor is what a wait result hands back as after: the state position of
// up to 64 runs, and an updated_at at or before which a run not named
// counts as already seen. The zero cursor names nothing and has no floor,
// so every state is new.
type cursor struct {
	marks map[int64]runMark
	// floor is set when more runs were known than the cursor names.
	floor *time.Time
}

// isNew reports whether a state is new relative to c.
func (c cursor) isNew(runID int64, m runMark, updatedAt time.Time) bool {
	if prev, ok := c.marks[runID]; ok {
		return prev.less(m)
	}
	if c.floor != nil && !updatedAt.After(*c.floor) {
		return false
	}
	return true
}

type cursorRun struct {
	runID     int64
	mark      runMark
	updatedAt time.Time
}

// newCursor names the CursorRuns most recent runs by updated_at and, when
// more are known, sets the floor to the oldest named run's updated_at. The
// floor never moves back past prev's.
func newCursor(runs []cursorRun, prev cursor) cursor {
	sort.Slice(runs, func(i, j int) bool {
		if !runs[i].updatedAt.Equal(runs[j].updatedAt) {
			return runs[i].updatedAt.After(runs[j].updatedAt)
		}
		return runs[i].runID > runs[j].runID
	})
	c := cursor{marks: map[int64]runMark{}, floor: prev.floor}
	named := runs
	if len(named) > CursorRuns {
		named = named[:CursorRuns]
		f := named[len(named)-1].updatedAt.Truncate(time.Second)
		if c.floor == nil || f.After(*c.floor) {
			c.floor = &f
		}
	}
	for _, r := range named {
		m := r.mark
		if p, ok := prev.marks[r.runID]; ok && m.less(p) {
			m = p
		}
		c.marks[r.runID] = m
	}
	return c
}

// encode writes "v1." plus base64url of: uvarint count, then per run
// uvarint run_id, uvarint attempt and a rank byte, ordered by run_id; then
// a flag byte, and when it is 1 a varint unix time in seconds.
func (c cursor) encode() string {
	ids := make([]int64, 0, len(c.marks))
	for id := range c.marks {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	var b []byte
	b = binary.AppendUvarint(b, uint64(len(ids)))
	for _, id := range ids {
		m := c.marks[id]
		b = binary.AppendUvarint(b, uint64(id))
		b = binary.AppendUvarint(b, uint64(m.attempt))
		b = append(b, byte(m.rank))
	}
	if c.floor == nil {
		b = append(b, 0)
	} else {
		b = append(b, 1)
		b = binary.AppendVarint(b, c.floor.Unix())
	}
	return cursorPrefix + base64.RawURLEncoding.EncodeToString(b)
}

// parseCursor reads s strictly: the prefix, at most CursorMaxLen bytes,
// canonical base64url, at most CursorRuns runs in increasing run_id order,
// ids and attempts of at least 1, ranks 1 to 3, a flag of 0 or 1 and no
// trailing bytes. The empty string is the zero cursor.
func parseCursor(s string) (cursor, error) {
	if s == "" {
		return cursor{}, nil
	}
	if len(s) > CursorMaxLen || !strings.HasPrefix(s, cursorPrefix) {
		return cursor{}, ErrBadCursor
	}
	b, err := base64.RawURLEncoding.Strict().DecodeString(s[len(cursorPrefix):])
	if err != nil {
		return cursor{}, ErrBadCursor
	}
	r := bytes.NewReader(b)
	n, err := binary.ReadUvarint(r)
	if err != nil || n > CursorRuns {
		return cursor{}, ErrBadCursor
	}
	c := cursor{marks: map[int64]runMark{}}
	var last uint64
	for i := uint64(0); i < n; i++ {
		id, err1 := binary.ReadUvarint(r)
		attempt, err2 := binary.ReadUvarint(r)
		rank, err3 := r.ReadByte()
		if err1 != nil || err2 != nil || err3 != nil ||
			id < 1 || id <= last || id > math.MaxInt64 || attempt < 1 || attempt > math.MaxInt64 || rank < 1 || rank > 3 {
			return cursor{}, ErrBadCursor
		}
		last = id
		c.marks[int64(id)] = runMark{attempt: int64(attempt), rank: int(rank)}
	}
	flag, err := r.ReadByte()
	if err != nil || flag > 1 {
		return cursor{}, ErrBadCursor
	}
	if flag == 1 {
		sec, err := binary.ReadVarint(r)
		if err != nil || sec < 0 || sec > 1<<40 {
			return cursor{}, ErrBadCursor
		}
		t := time.Unix(sec, 0).UTC()
		c.floor = &t
	}
	if r.Len() != 0 {
		return cursor{}, ErrBadCursor
	}
	// Varints have more than one encoding; only the canonical one is
	// accepted, so a cursor has exactly one spelling.
	if c.encode() != s {
		return cursor{}, ErrBadCursor
	}
	return c, nil
}
