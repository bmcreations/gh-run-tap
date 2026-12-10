package hub

import (
	"sort"
	"strconv"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
)

// Poll path limits from slice 4 spec section 10.
const (
	// PRsKept caps the pull request numbers a polled run carries.
	PRsKept = 64
	// NewPerSelector caps the uncached runs one selector's result may
	// ingest per cycle.
	NewPerSelector = 10
)

// Selector is one distinct subscription target across all connections.
// Exactly one of SHA, PR and Workflow is set.
type Selector struct {
	Repo     string
	SHA      string
	PR       int64
	Workflow string
	// Since is the earliest time an unexpired subscription with this
	// target was made.
	Since time.Time
}

// Key identifies the selector across poll sets.
func (s Selector) Key() string {
	switch {
	case s.SHA != "":
		return s.Repo + " sha " + s.SHA
	case s.PR != 0:
		return s.Repo + " pr " + strconv.FormatInt(s.PR, 10)
	default:
		return s.Repo + " workflow " + s.Workflow
	}
}

func (s Selector) asSub() *sub {
	return &sub{repo: s.Repo, sha: s.SHA, pr: s.PR, workflow: s.Workflow, expires: time.Unix(1<<40, 0)}
}

// TrackedRun is a cached run that is not completed and that a
// subscription still covers.
type TrackedRun struct {
	Repo  string
	RunID int64
}

// Key identifies the run across poll sets.
func (r TrackedRun) Key() string { return keyOf(r.Repo, r.RunID) }

// PollSet is what the reconciler polls in one cycle (slice 4 spec section
// 4.2). Both lists are sorted by Key.
type PollSet struct {
	Selectors []Selector
	Runs      []TrackedRun
}

// Empty reports whether the set holds nothing to poll.
func (p PollSet) Empty() bool { return len(p.Selectors) == 0 && len(p.Runs) == 0 }

// PollSet returns the selectors of unexpired subscriptions and the cached
// runs, not completed, that one of them matches.
func (h *Hub) PollSet() PollSet {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := h.now()
	var live []*sub
	sels := map[string]*Selector{}
	for _, subs := range h.subs {
		for _, s := range subs {
			if !now.Before(s.expires) {
				continue
			}
			live = append(live, s)
			sel := Selector{Repo: s.repo, SHA: s.sha, PR: s.pr, Workflow: s.workflow, Since: s.created}
			if have, ok := sels[sel.Key()]; !ok {
				sels[sel.Key()] = &sel
			} else if s.created.Before(have.Since) {
				have.Since = s.created
			}
		}
	}
	var out PollSet
	for _, sel := range sels {
		out.Selectors = append(out.Selectors, *sel)
	}
	sort.Slice(out.Selectors, func(i, j int) bool { return out.Selectors[i].Key() < out.Selectors[j].Key() })
	for _, st := range h.runs {
		if st.ev.Action == "completed" || now.Sub(st.seen) > RunTTL {
			continue
		}
		for _, s := range live {
			if s.matches(st.ev, now) {
				out.Runs = append(out.Runs, TrackedRun{Repo: st.ev.Repo, RunID: st.ev.RunID})
				break
			}
		}
	}
	sort.Slice(out.Runs, func(i, j int) bool { return out.Runs[i].Key() < out.Runs[j].Key() })
	return out
}

// Found says which request returned a polled run.
type Found struct {
	// Selector is the selector whose query found the run, nil for a
	// tracked run's own GET.
	Selector *Selector
}

// PollResult counts what ApplyPolled did with one response's runs.
type PollResult struct {
	// Recovered runs moved a cached run to a higher state (section 4.4,
	// first row). Added runs were uncached and ingested. Both are
	// delivered like webhook events.
	Recovered int
	Added     int
	// Refreshed runs were cached in the same pending state; their seen
	// and activity times moved.
	Refreshed int
	// Ignored runs changed nothing, Rejected ones were refused by the
	// ingest core (duplicate, stale or superseded), and Deferred ones
	// were uncached runs left for a later cycle by NewPerSelector.
	Ignored  int
	Rejected int
	Deferred int
	// Fanout counts connections sent an event.
	Fanout int
}

// ApplyPolled applies the runs of one poll response by the table in slice
// 4 spec section 4.4. Each row is decided before the ingest core runs, so
// a run the table ignores leaves the dedupe set, the counters and the
// dirty flag as they were. Uncached runs are taken newest first, at most
// NewPerSelector of them.
func (h *Hub) ApplyPolled(evs []*event.Event, f Found) PollResult {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := h.now()
	var res PollResult

	type candidate struct {
		e         *event.Event
		skipFresh bool
	}
	var fresh []candidate
	for _, e := range evs {
		var cachedPRs []int64
		st, cached := h.runs[runKey(e)]
		if cached && now.Sub(st.seen) <= RunTTL {
			cachedPRs = st.ev.AllPRs()
		} else {
			cached = false
		}
		e.MergePRs(cachedPRs, PRsKept)
		if f.Selector != nil && f.Selector.PR != 0 {
			e.MergePRs(append(append([]int64{}, e.AllPRs()...), f.Selector.PR), PRsKept)
		}

		if cached {
			prev := st.ev
			cmp := compareState(e, prev)
			switch {
			case cmp > 0:
				v, n := h.ingest(e, now, false)
				if v == Delivered {
					res.Recovered++
					res.Fanout += n
					h.recovered++
					h.recoveredSinceDel++
				} else {
					res.Rejected++
				}
			case cmp == 0 && prev.Action != "completed":
				h.refresh(st, now, now, e.UpdatedAt)
				res.Refreshed++
			default:
				res.Ignored++
			}
			continue
		}

		if f.Selector == nil || !f.Selector.asSub().matchesTarget(e) {
			res.Ignored++
			continue
		}
		age := now.Sub(e.UpdatedAt)
		switch {
		case e.Action != "completed":
			fresh = append(fresh, candidate{e, true})
		case f.Selector.Workflow != "":
			if age <= Freshness && !e.UpdatedAt.Before(f.Selector.Since) {
				fresh = append(fresh, candidate{e, false})
			} else {
				res.Ignored++
			}
		case age <= Freshness:
			fresh = append(fresh, candidate{e, false})
		default:
			res.Ignored++
		}
	}

	sort.SliceStable(fresh, func(i, j int) bool { return fresh[i].e.UpdatedAt.After(fresh[j].e.UpdatedAt) })
	for i, c := range fresh {
		if i >= NewPerSelector {
			res.Deferred++
			continue
		}
		v, n := h.ingest(c.e, now, c.skipFresh)
		if v == Delivered {
			res.Added++
			res.Fanout += n
		} else {
			res.Rejected++
		}
	}
	return res
}

// PolledUnchanged applies a 304 to a tracked run's own GET: the run is in
// the state the last 200 showed, so a cached pending run has seen and
// polled_at refresh as in section 4.4's second row. activity_at keeps its
// value, since a 304 carries no updated_at. It reports whether the run was
// cached and pending.
func (h *Hub) PolledUnchanged(repo string, runID int64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	st, ok := h.runs[keyOf(repo, runID)]
	if !ok || st.ev.Action == "completed" {
		return false
	}
	now := h.now()
	h.refresh(st, now, now, time.Time{})
	return true
}

// compareState orders two states of one run by attempt, then rank.
func compareState(a, b *event.Event) int {
	switch {
	case a.Attempt != b.Attempt:
		if a.Attempt > b.Attempt {
			return 1
		}
		return -1
	default:
		ra, rb := event.Rank(a.Action), event.Rank(b.Action)
		if ra > rb {
			return 1
		}
		if ra < rb {
			return -1
		}
		return 0
	}
}

// matchesTarget is matches without the expiry check, for a sub built by
// asSub.
func (s *sub) matchesTarget(e *event.Event) bool { return s.matches(e, time.Time{}) }

// ReconcileReport is the reconciler's part of the reconcile status object.
type ReconcileReport struct {
	State       string
	LastOKAt    time.Time
	PausedUntil time.Time
	// LastError is one of "http <code>", "timeout", "exit <n>" and "bad
	// output", or empty.
	LastError   string
	Calls       uint64
	NotModified uint64
}

// ReconcileStatus is the status reply's reconcile object (slice 4 spec
// section 6).
type ReconcileStatus struct {
	State                  string     `json:"state"`
	LastOKAt               *time.Time `json:"last_ok_at"`
	PausedUntil            *time.Time `json:"paused_until"`
	LastError              *string    `json:"last_error"`
	Calls                  uint64     `json:"calls"`
	NotModified            uint64     `json:"not_modified"`
	Recovered              uint64     `json:"recovered"`
	RecoveredSinceDelivery uint64     `json:"recovered_since_delivery"`
	Stuck                  uint64     `json:"stuck"`
}

// SetReconcile records the reconciler's part of the status object. The
// recovered counters are the hub's and are not touched.
func (h *Hub) SetReconcile(r ReconcileReport) {
	h.mu.Lock()
	h.reconcile = &r
	h.mu.Unlock()
}

// reconcileStatus builds the object, called with h.mu held.
func (h *Hub) reconcileStatus() *ReconcileStatus {
	if h.reconcile == nil {
		return nil
	}
	r := h.reconcile
	st := &ReconcileStatus{
		State:                  r.State,
		LastOKAt:               timePtr(r.LastOKAt),
		PausedUntil:            timePtr(r.PausedUntil),
		Calls:                  r.Calls,
		NotModified:            r.NotModified,
		Recovered:              h.recovered,
		RecoveredSinceDelivery: h.recoveredSinceDel,
		Stuck:                  h.stuck,
	}
	if r.LastError != "" {
		e := r.LastError
		st.LastError = &e
	}
	return st
}
