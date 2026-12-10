package hub

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"
	"unicode/utf8"

	"github.com/bmcreations/gh-run-tap/internal/event"
)

// Snapshot limits and rules from slice 4 spec sections 3.1 to 3.3.
const (
	// SnapshotVersion is the state file's "v".
	SnapshotVersion = 1
	// MaxAllPRs caps the pull request numbers a saved run keeps.
	MaxAllPRs = 64
	// SeenRefreshGrain is how old the saved seen of a run must be before
	// a refresh that only moves seen marks the hub dirty.
	SeenRefreshGrain = time.Hour
)

// Snapshot is what the state file holds. It carries no secret, token, raw
// payload, header, ETag or subscription.
type Snapshot struct {
	V       int            `json:"v"`
	SavedAt time.Time      `json:"saved_at"`
	Dedupe  []DedupeRecord `json:"dedupe"`
	Runs    []RunRecord    `json:"runs"`

	gen uint64 // the hub's change count when Export ran
}

// DedupeRecord is one delivery id and when the hub first saw it.
type DedupeRecord struct {
	ID string    `json:"id"`
	At time.Time `json:"at"`
}

// RunRecord is one cached run. The optional times stay absent until the
// poll path (activity_at, polled_at) or the stuck notice (stuck_at) sets
// them.
type RunRecord struct {
	Seen       time.Time  `json:"seen"`
	ActivityAt *time.Time `json:"activity_at,omitempty"`
	StuckAt    *time.Time `json:"stuck_at,omitempty"`
	PolledAt   *time.Time `json:"polled_at,omitempty"`
	// StuckUnsent is true when stuck_at was set with no subscriber, so
	// no notice went out. Absent means the notice was sent.
	StuckUnsent bool     `json:"stuck_unsent,omitempty"`
	AllPRs      []int64  `json:"all_prs"`
	Event       RunEvent `json:"event"`
}

// RunEvent is the normalized part of an event. line, url, prs, replay and
// sub_ids are rebuilt on load.
type RunEvent struct {
	Repo       string    `json:"repo"`
	RunID      int64     `json:"run_id"`
	Attempt    int64     `json:"attempt"`
	Action     string    `json:"action"`
	Conclusion *string   `json:"conclusion"`
	Status     string    `json:"status"`
	Trigger    string    `json:"event"`
	Workflow   string    `json:"workflow"`
	SHA        string    `json:"sha"`
	Branch     *string   `json:"branch"`
	Title      string    `json:"title"`
	UpdatedAt  time.Time `json:"updated_at"`
	Delivery   string    `json:"delivery"`
}

// PersistStatus is the persist object of the status reply (slice 4 spec
// section 6).
type PersistStatus struct {
	// Loaded is ok, absent, bad or off.
	Loaded         string     `json:"loaded"`
	RestoredRuns   int        `json:"restored_runs"`
	RestoredDedupe int        `json:"restored_dedupe"`
	Dropped        int        `json:"dropped"`
	LastSaveAt     *time.Time `json:"last_save_at"`
	SaveErrors     uint64     `json:"save_errors"`
	// LastSaveFailed is set while the newest save attempt failed. D12
	// reads it; save_errors alone counts every failure since start.
	LastSaveFailed bool `json:"last_save_failed,omitempty"`
}

// Persist load outcomes.
const (
	LoadedOK     = "ok"
	LoadedAbsent = "absent"
	LoadedBad    = "bad"
	LoadedOff    = "off"
)

// SetPersist records the load outcome the status reply reports. Until it
// is called, Status has no persist object.
func (h *Hub) SetPersist(p PersistStatus) {
	h.mu.Lock()
	h.persist = &p
	h.mu.Unlock()
}

func timePtr(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	t = t.UTC()
	return &t
}

// Export copies the dedupe set and the live run cache. Only the copy
// happens under the lock; building the records and marshalling happen
// outside it.
func (h *Hub) Export() Snapshot {
	h.mu.Lock()
	now := h.now()
	h.pruneDedupe(now)
	snap := Snapshot{V: SnapshotVersion, SavedAt: now.UTC(), gen: h.gen}
	snap.Dedupe = make([]DedupeRecord, len(h.dedupeLog))
	for i, d := range h.dedupeLog {
		snap.Dedupe[i] = DedupeRecord{ID: d.id, At: d.at.UTC()}
	}
	live := h.sortedRuns(now)
	runs := make([]runState, len(live))
	for i, st := range live {
		runs[i] = *st // cached events are never changed in place
	}
	h.mu.Unlock()

	snap.Runs = make([]RunRecord, len(runs))
	for i, st := range runs {
		e := st.ev
		all := e.AllPRs()
		all = append([]int64{}, all[:min(len(all), MaxAllPRs)]...)
		snap.Runs[i] = RunRecord{
			Seen:        st.seen.UTC(),
			ActivityAt:  timePtr(st.activityAt),
			StuckAt:     timePtr(st.stuckAt),
			PolledAt:    timePtr(st.polledAt),
			StuckUnsent: st.stuckUnsent && !st.stuckAt.IsZero(),
			AllPRs:      all,
			Event: RunEvent{
				Repo: e.Repo, RunID: e.RunID, Attempt: e.Attempt, Action: e.Action,
				Conclusion: e.Conclusion, Status: e.Status, Trigger: e.Trigger,
				Workflow: e.Workflow, SHA: e.SHA, Branch: e.Branch, Title: e.Title,
				UpdatedAt: e.UpdatedAt.UTC(), Delivery: e.Delivery,
			},
		}
	}
	return snap
}

// Dirty reports whether state changed since the last successful save.
func (h *Hub) Dirty() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.gen != h.savedGen
}

// Saved records the outcome of writing snap. A success clears the dirty
// mark up to snap's change count, remembers each run's written seen for
// the hourly refresh rule, and stamps last_save_at; a failure is counted.
// It reports whether err starts a failure streak, so the caller logs one
// line per streak.
func (h *Hub) Saved(snap Snapshot, err error) (streakStart bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.persist == nil {
		h.persist = &PersistStatus{Loaded: LoadedOff}
	}
	p := h.persist
	if err != nil {
		streakStart = !p.LastSaveFailed
		p.SaveErrors++
		p.LastSaveFailed = true
		return streakStart
	}
	p.LastSaveFailed = false
	p.LastSaveAt = timePtr(h.now())
	if snap.gen > h.savedGen {
		h.savedGen = snap.gen
	}
	for _, r := range snap.Runs {
		if st, ok := h.runs[keyOf(r.Event.Repo, r.Event.RunID)]; ok && r.Seen.After(st.savedSeen) {
			st.savedSeen = r.Seen
		}
	}
	return false
}

// RefreshSeen is the poll path's hook for a run it found unchanged (slice 4
// spec section 4.4): seen moves to now, polled_at and activity_at take the
// given times (a zero time leaves one as it is). It marks the hub dirty
// only when the seen last written for the run is more than
// SeenRefreshGrain old, so an idle poll cycle writes nothing and a
// long-tracked run costs one write an hour. It reports whether the run is
// cached.
func (h *Hub) RefreshSeen(repo string, runID int64, polledAt, activityAt time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	st, ok := h.runs[keyOf(repo, runID)]
	if !ok {
		return false
	}
	h.refresh(st, h.now(), polledAt, activityAt)
	return true
}

// refresh is RefreshSeen's core, called with h.mu held.
func (h *Hub) refresh(st *runState, now, polledAt, activityAt time.Time) {
	st.seen = now
	if !polledAt.IsZero() {
		st.polledAt = polledAt.UTC()
	}
	if !activityAt.IsZero() {
		if st.stuckUnsent && !activityAt.Equal(st.activity()) {
			// The latch reached no one and the run has moved since: drop
			// it, so the next stall notifies whoever is watching then.
			st.stuckAt = time.Time{}
			st.stuckUnsent = false
			h.gen++
		}
		st.activityAt = activityAt.UTC()
	}
	if now.Sub(st.savedSeen) > SeenRefreshGrain {
		h.gen++
	}
}

// ErrBadSnapshot wraps a whole-file failure: the file is not a snapshot
// this build reads.
var ErrBadSnapshot = errors.New("bad snapshot")

// RestoreResult counts what Restore loaded. Dropped counts entries that
// failed validation; entries past 24 h or over a cap are left out without
// being counted.
type RestoreResult struct {
	Runs    int
	Dedupe  int
	Dropped int
}

// clip cuts s to n runes, marking a cut with "…", so a value from the file
// cannot make a log line long.
func clip(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n]) + "…"
}

// Restore replaces the hub's dedupe set and run cache with the snapshot in
// b (slice 4 spec section 3.3). The file is untrusted input: each dedupe id
// must fit the delivery pattern and each run goes through event.Build, the
// validation and Sanitize calls a webhook gets. An entry that fails is
// dropped and counted. Future times are clamped to now, entries past 24 h
// are left out, and over a cap the newest win. A JSON error or a "v" other
// than SnapshotVersion is a whole-file failure wrapping ErrBadSnapshot, and
// the hub is left unchanged.
func (h *Hub) Restore(b []byte) (RestoreResult, error) {
	var top struct {
		V      json.RawMessage   `json:"v"`
		Dedupe []json.RawMessage `json:"dedupe"`
		Runs   []json.RawMessage `json:"runs"`
	}
	if err := json.Unmarshal(b, &top); err != nil {
		return RestoreResult{}, fmt.Errorf("%w: %v", ErrBadSnapshot, err)
	}
	var v int
	if err := json.Unmarshal(top.V, &v); err != nil || v != SnapshotVersion {
		return RestoreResult{}, fmt.Errorf("%w: version %s, this build reads %d", ErrBadSnapshot, clip(string(top.V), 32), SnapshotVersion)
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	now := h.now().UTC()
	clamp := func(t time.Time) time.Time {
		if t.After(now) {
			return now
		}
		return t.UTC()
	}
	var res RestoreResult

	dedupe := map[string]time.Time{}
	var log []dedupeEntry
	for _, raw := range top.Dedupe {
		var d DedupeRecord
		if json.Unmarshal(raw, &d) != nil || !event.ValidDelivery(d.ID) || d.At.IsZero() {
			res.Dropped++
			continue
		}
		if _, dup := dedupe[d.ID]; dup {
			res.Dropped++
			continue
		}
		at := clamp(d.At)
		if now.Sub(at) > DedupeTTL {
			continue
		}
		dedupe[d.ID] = at
		log = append(log, dedupeEntry{d.ID, at})
	}
	sort.SliceStable(log, func(i, j int) bool { return log[i].at.Before(log[j].at) })
	if len(log) > DedupeMax {
		for _, d := range log[:len(log)-DedupeMax] {
			delete(dedupe, d.id)
		}
		log = log[len(log)-DedupeMax:]
	}

	runs := map[string]*runState{}
	for _, raw := range top.Runs {
		st, ok := restoreRun(raw, clamp)
		if !ok {
			res.Dropped++
			continue
		}
		if now.Sub(st.seen) > RunTTL {
			continue
		}
		key := runKey(st.ev)
		if prev, dup := runs[key]; dup {
			res.Dropped++
			if !outranks(st, prev) {
				continue
			}
		}
		runs[key] = st
	}
	if len(runs) > RunMax {
		all := make([]*runState, 0, len(runs))
		for _, st := range runs {
			all = append(all, st)
		}
		sort.Slice(all, func(i, j int) bool { return all[i].seen.After(all[j].seen) })
		for _, st := range all[RunMax:] {
			delete(runs, runKey(st.ev))
		}
	}

	h.dedupe, h.dedupeLog, h.runs = dedupe, log, runs
	h.savedGen = h.gen
	res.Dedupe, res.Runs = len(log), len(runs)
	return res, nil
}

// outranks reports whether a holds a later state of the run than b: a
// higher attempt, a higher rank, or the same state seen later.
func outranks(a, b *runState) bool {
	if a.ev.Attempt != b.ev.Attempt {
		return a.ev.Attempt > b.ev.Attempt
	}
	if ra, rb := event.Rank(a.ev.Action), event.Rank(b.ev.Action); ra != rb {
		return ra > rb
	}
	return a.seen.After(b.seen)
}

// restoreRun decodes and revalidates one saved run.
func restoreRun(raw json.RawMessage, clamp func(time.Time) time.Time) (*runState, bool) {
	var r RunRecord
	if json.Unmarshal(raw, &r) != nil || r.Seen.IsZero() || r.Event.UpdatedAt.IsZero() {
		return nil, false
	}
	re := r.Event
	f := event.Fields{
		Delivery: re.Delivery, Repo: re.Repo, RunID: re.RunID, Attempt: re.Attempt,
		Action: re.Action, Status: re.Status, Trigger: re.Trigger, Workflow: re.Workflow,
		SHA: re.SHA, Branch: re.Branch, Title: re.Title,
		PRs:       r.AllPRs[:min(len(r.AllPRs), MaxAllPRs)],
		UpdatedAt: clamp(re.UpdatedAt).Format(time.RFC3339Nano),
	}
	if re.Conclusion != nil {
		f.Conclusion = *re.Conclusion
	}
	e, err := event.Build(f)
	if err != nil {
		return nil, false
	}
	st := &runState{ev: e, seen: clamp(r.Seen)}
	st.savedSeen = st.seen
	for _, p := range []struct {
		src *time.Time
		dst *time.Time
	}{{r.ActivityAt, &st.activityAt}, {r.StuckAt, &st.stuckAt}, {r.PolledAt, &st.polledAt}} {
		if p.src != nil && !p.src.IsZero() {
			*p.dst = clamp(*p.src)
		}
	}
	if stuckThreshold(e.Action) == 0 || st.polledAt.IsZero() {
		// A stuck_at the hub could not have set: a state that is never
		// stuck, or no confirming poll.
		st.stuckAt = time.Time{}
	}
	st.stuckUnsent = r.StuckUnsent && !st.stuckAt.IsZero()
	return st, true
}
