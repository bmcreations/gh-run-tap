package hub

import (
	"fmt"
	"sort"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
)

// Stuck notice limits (slice 4 spec sections 5.1 and 5.5).
const (
	// StuckRequested and StuckInProgress are how long a poll must find a
	// run unchanged in that state before the notice fires.
	StuckRequested  = 15 * time.Minute
	StuckInProgress = 60 * time.Minute
	// StuckPerCycle caps the notices one poll cycle fires; the rest wait
	// for the next cycle.
	StuckPerCycle = 5
)

// stuckThreshold returns the threshold for a run's state, or 0 for a state
// that is never stuck.
func stuckThreshold(action string) time.Duration {
	switch action {
	case "requested":
		return StuckRequested
	case "in_progress":
		return StuckInProgress
	}
	return 0
}

// activity returns U of section 5.1: the updated_at the last poll saw, or
// the cached event's own when no poll has reported one since the entry
// was cached.
func (st *runState) activity() time.Time {
	if !st.activityAt.IsZero() {
		return st.activityAt
	}
	return st.ev.UpdatedAt
}

// stuckNow reports whether st's latest confirming poll still finds it
// unchanged for at least its state's threshold. stuckAt is only the
// once-per-state latch: updated_at can move after the notice without a
// transition, and a replay must not then claim a stuck age below the
// threshold.
func (st *runState) stuckNow() bool {
	limit := stuckThreshold(st.ev.Action)
	return limit > 0 && !st.polledAt.IsZero() && st.polledAt.Sub(st.activity()) >= limit
}

// stuckS returns whole seconds from the run's activity to t, at least 1.
func (st *runState) stuckS(t time.Time) int64 {
	s := int64(t.Sub(st.activity()) / time.Second)
	if s < 1 {
		s = 1
	}
	return s
}

// StuckResult is what one FireStuck call did.
type StuckResult struct {
	// Fired counts the notices sent, Deferred the runs that qualified
	// past the per-cycle cap, and Unwatched the runs latched as stuck
	// with no matching subscription: they send nothing and use no slot,
	// and a later subscriber's replay still carries stuck_s.
	Fired, Deferred, Unwatched int
	// Fanout counts the connections that received a notice.
	Fanout int
}

// FireStuck marks the runs whose latest confirming poll, made at or after
// since, found them unchanged for at least the threshold, and delivers one
// notice for each to the matching subscriptions. The reconciler calls it
// once at the end of a cycle that ended in state ok, with since set to the
// cycle's start, so no notice fires while polls fail or from a poll made
// in an earlier cycle.
// A notice is a clone of the cached state with stuck_s and polled_at set;
// it does not pass through ingest, so the dedupe set and rank check are
// untouched (slice 4 spec section 5.2).
func (h *Hub) FireStuck(since time.Time) StuckResult {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := h.now()

	var due []*runState
	for _, st := range h.runs {
		if now.Sub(st.seen) > RunTTL || !st.stuckAt.IsZero() || st.polledAt.Before(since) || !st.stuckNow() {
			continue
		}
		due = append(due, st)
	}
	sort.Slice(due, func(i, j int) bool {
		a, b := due[i].activity(), due[j].activity()
		if !a.Equal(b) {
			return a.Before(b)
		}
		return runKey(due[i].ev) < runKey(due[j].ev)
	})

	var res StuckResult
	for _, st := range due {
		watched := h.watched(st, now)
		if watched && res.Fired >= StuckPerCycle {
			res.Deferred++
			continue
		}
		st.stuckAt = now.UTC()
		st.stuckUnsent = !watched
		h.gen++
		if !watched {
			res.Unwatched++
			continue
		}
		h.stuck++
		res.Fired++
		res.Fanout += h.fanStuck(st, now)
	}
	return res
}

// watched reports whether any subscription matches st, called with h.mu
// held.
func (h *Hub) watched(st *runState, now time.Time) bool {
	for _, subs := range h.subs {
		for _, s := range subs {
			if s.matches(st.ev, now) {
				return true
			}
		}
	}
	return false
}

// fanStuck delivers st's notice to every connection with a matching
// subscription, called with h.mu held. st.ev is never modified: Export
// reads it without the lock.
func (h *Hub) fanStuck(st *runState, now time.Time) int {
	n := 0
	for sink, subs := range h.subs {
		var ids []string
		for _, s := range subs {
			if s.matches(st.ev, now) {
				ids = append(ids, s.id)
			}
		}
		if len(ids) == 0 {
			continue
		}
		c := st.ev.Clone()
		c.Replay = false
		c.SubIDs = ids
		c.StuckS = st.stuckS(st.polledAt)
		polled := st.polledAt
		c.PolledAt = &polled
		c.Delivery = fmt.Sprintf("%s%d-%d-%d-s", event.PollPrefix, c.RunID, c.Attempt, event.Rank(c.Action))
		c.Line = event.Line(c, now)
		sink.Deliver(c)
		n++
	}
	return n
}
