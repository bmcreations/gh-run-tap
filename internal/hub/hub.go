// Package hub is the agent-agnostic core of the daemon: the dedupe set,
// freshness window, run state cache, subscription table and fan-out. It
// knows nothing about HTTP, sockets or MCP.
package hub

import (
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
)

// Defaults from spec section 9.
const (
	DedupeMax     = 4096
	DedupeTTL     = 24 * time.Hour
	Freshness     = 24 * time.Hour
	RunMax        = 2048
	RunTTL        = 24 * time.Hour
	SubsPerConn   = 32
	DefaultTTL    = 24 * time.Hour
	MaxTTLMinutes = 7 * 24 * 60
	// ReplayMax caps the replayed states one subscribe returns. It equals
	// tapsock.QueueCap, the per-connection queue, which this package
	// cannot import.
	ReplayMax = 256
)

// Sink receives what the fan-out sends to one connection. Every method must
// return without waiting on the reader: the hub calls them with its lock
// held.
type Sink interface {
	Deliver(ev *event.Event)
	Expire(subID string)
	Close()
}

// Counter names. Every rejection and drop increments one; Status reports
// them all, zeros included.
const (
	CountNotFound   = "not_found"
	CountMethod     = "method"
	CountHost       = "host"
	CountOrigin     = "origin"
	CountTooLarge   = "too_large"
	CountReadError  = "read_error"
	CountSignature  = "signature"
	CountBadJSON    = "bad_json"
	CountOtherEvent = "other_event"
	CountInvalid    = "invalid_payload"
	CountDuplicate  = "duplicate"
	CountStale      = "stale"
	CountSuperseded = "superseded"
)

var counterNames = []string{
	CountNotFound, CountMethod, CountHost, CountOrigin, CountTooLarge,
	CountReadError, CountSignature, CountBadJSON, CountOtherEvent,
	CountInvalid, CountDuplicate, CountStale, CountSuperseded,
}

// Verdict is what Ingest did with an event.
type Verdict string

const (
	Delivered  Verdict = "delivered"
	Duplicate  Verdict = "duplicate"
	Stale      Verdict = "stale"
	Superseded Verdict = "superseded"
)

type runState struct {
	ev   *event.Event // highest attempt, highest rank seen
	seen time.Time

	// activityAt, polledAt and stuckAt are set by the poll path and the
	// stuck notice (slice 4 spec sections 4.4 and 5). savedSeen is the seen
	// last written to the state file, for the hourly refresh rule.
	// stuckUnsent marks a stuckAt set while no subscription matched, so no
	// notice went out; a poll that sees updated_at move clears it.
	activityAt  time.Time
	polledAt    time.Time
	stuckAt     time.Time
	savedSeen   time.Time
	stuckUnsent bool
}

type dedupeEntry struct {
	id string
	at time.Time
}

type sub struct {
	id       string
	sink     Sink
	repo     string
	sha      string
	pr       int64
	workflow string
	expires  time.Time
	// created is when the subscription was made, for the poll set's
	// earliest-subscription time (slice 4 spec section 4.2).
	created time.Time
}

func (s *sub) matches(e *event.Event, now time.Time) bool {
	if !now.Before(s.expires) || s.repo != e.Repo {
		return false
	}
	switch {
	case s.sha != "":
		return strings.HasPrefix(e.SHA, s.sha)
	case s.pr != 0:
		for _, n := range e.AllPRs() {
			if n == s.pr {
				return true
			}
		}
		return false
	default:
		return s.workflow == e.Workflow
	}
}

// Hub holds all daemon state. It is safe for concurrent use.
type Hub struct {
	now func() time.Time

	mu       sync.Mutex
	started  time.Time
	lastDel  time.Time
	lastPing time.Time
	// pingHook is the hook_id of the last verified ping, 0 when it had
	// none.
	pingHook int64
	counters map[string]uint64

	dedupe    map[string]time.Time
	dedupeLog []dedupeEntry

	runs map[string]*runState

	nextSub int
	subs    map[Sink][]*sub

	// gen counts changes the state file must hold; savedGen is gen as of
	// the last successful save. They differ while the hub is dirty.
	gen      uint64
	savedGen uint64
	// persist is the status reply's persist object, nil until the daemon
	// reports a load outcome.
	persist *PersistStatus

	// reconcile is the reconciler's own part of the status reply's
	// reconcile object, nil until the daemon reports one. recovered and
	// recoveredSinceDel are the hub's part: the poll path counts them
	// under this lock, and RecordDelivery resets the second.
	reconcile         *ReconcileReport
	recovered         uint64
	recoveredSinceDel uint64
	// stuck counts stuck notices fired since start (section 5.2).
	stuck uint64
}

// New returns an empty hub. now may be nil for time.Now.
func New(now func() time.Time) *Hub {
	if now == nil {
		now = time.Now
	}
	return &Hub{
		now:      now,
		started:  now().UTC(),
		counters: map[string]uint64{},
		dedupe:   map[string]time.Time{},
		runs:     map[string]*runState{},
		subs:     map[Sink][]*sub{},
	}
}

// Count increments a counter.
func (h *Hub) Count(name string) {
	h.mu.Lock()
	h.counters[name]++
	h.mu.Unlock()
}

// RecordDelivery stamps last_delivery_at; call it for every verified
// delivery.
func (h *Hub) RecordDelivery() {
	h.mu.Lock()
	h.lastDel = h.now().UTC()
	h.recoveredSinceDel = 0
	h.mu.Unlock()
}

// RecordPing stamps last_ping_at and records hookID, the hook_id from the
// verified ping body, as last_ping_hook_id. Both change together, so a
// status never pairs a new time with an old id. A hookID of 0 or less
// means the body had none and clears the id.
func (h *Hub) RecordPing(hookID int64) {
	h.mu.Lock()
	h.lastPing = h.now().UTC()
	h.pingHook = max(hookID, 0)
	h.mu.Unlock()
}

func runKey(e *event.Event) string { return keyOf(e.Repo, e.RunID) }

func keyOf(repo string, runID int64) string {
	return repo + "#" + strconv.FormatInt(runID, 10)
}

// Ingest applies the dedupe set, freshness window and rank rule of spec
// section 3.4, caches the new state and fans it out. It returns the verdict
// and how many connections received the event.
func (h *Hub) Ingest(e *event.Event) (Verdict, int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.ingest(e, h.now(), false)
}

// ingest is Ingest's core, called with h.mu held. skipFresh skips the
// freshness window; only the poll path sets it, for a run that is still
// pending (slice 4 spec section 4.4).
func (h *Hub) ingest(e *event.Event, now time.Time, skipFresh bool) (Verdict, int) {
	h.pruneDedupe(now)
	if _, ok := h.dedupe[e.Delivery]; ok {
		h.counters[CountDuplicate]++
		return Duplicate, 0
	}
	h.dedupe[e.Delivery] = now
	h.dedupeLog = append(h.dedupeLog, dedupeEntry{e.Delivery, now})
	h.pruneDedupe(now)
	h.gen++ // a new dedupe entry, and any transition cached below

	if !skipFresh && now.Sub(e.UpdatedAt) > Freshness {
		h.counters[CountStale]++
		return Stale, 0
	}

	key := runKey(e)
	st, ok := h.runs[key]
	if ok && now.Sub(st.seen) > RunTTL {
		// Expired but not yet swept: it no longer counts as cached, so it
		// cannot supersede a newer arrival.
		delete(h.runs, key)
		ok = false
	}
	if ok {
		prev := st.ev
		if e.Attempt < prev.Attempt ||
			(e.Attempt == prev.Attempt && event.Rank(e.Action) <= event.Rank(prev.Action)) {
			h.counters[CountSuperseded]++
			return Superseded, 0
		}
		// Keep the PR numbers the cache already knew: a webhook can carry
		// an empty pull_requests for a run a poll tied to a PR. The cap
		// limits what the cache adds, never the delivery's own list.
		own := e.AllPRs()
		e.MergePRs(append(append([]int64{}, own...), prev.AllPRs()...), max(PRsKept, len(own)))
	} else {
		h.makeRoom(now)
	}
	h.runs[key] = &runState{ev: e, seen: now}

	n := 0
	for sink, subs := range h.subs {
		var ids []string
		for _, s := range subs {
			if s.matches(e, now) {
				ids = append(ids, s.id)
			}
		}
		if len(ids) > 0 {
			c := e.Clone()
			c.SubIDs = ids
			sink.Deliver(c)
			n++
		}
	}
	return Delivered, n
}

func (h *Hub) pruneDedupe(now time.Time) {
	for len(h.dedupeLog) > 0 {
		head := h.dedupeLog[0]
		if len(h.dedupeLog) <= DedupeMax && now.Sub(head.at) <= DedupeTTL {
			break
		}
		delete(h.dedupe, head.id)
		h.dedupeLog = h.dedupeLog[1:]
	}
}

// makeRoom keeps the run cache under RunMax before an insert: expired runs
// go first, then the one seen longest ago.
func (h *Hub) makeRoom(now time.Time) {
	if len(h.runs) < RunMax {
		return
	}
	var oldestKey string
	var oldest time.Time
	for k, st := range h.runs {
		if now.Sub(st.seen) > RunTTL {
			delete(h.runs, k)
			continue
		}
		if oldestKey == "" || st.seen.Before(oldest) {
			oldestKey, oldest = k, st.seen
		}
	}
	if len(h.runs) >= RunMax {
		delete(h.runs, oldestKey)
	}
}

// SubRequest is a subscribe request as the socket receives it.
type SubRequest struct {
	Repo       string
	SHA        string
	PR         int64
	Workflow   string
	TTLMinutes int
	// ExpiresAt, when set, replaces TTLMinutes. Adapters use it to
	// re-send a subscription with its original expiry after a reconnect.
	ExpiresAt *time.Time
}

// Subscription describes one subscription.
type Subscription struct {
	ID        string    `json:"sub_id"`
	Repo      string    `json:"repo"`
	SHA       string    `json:"sha,omitempty"`
	PR        int64     `json:"pr,omitempty"`
	Workflow  string    `json:"workflow,omitempty"`
	ExpiresAt time.Time `json:"expires_at"`
}

// Errors returned by Subscribe. Each is a code the socket passes on.
var (
	ErrBadRequest = errors.New("bad_request")
	ErrTooMany    = errors.New("too_many_subscriptions")
)

var hexRe = regexp.MustCompile(`^[0-9a-f]{7,64}$`)

func badRequest(msg string) error { return fmt.Errorf("%w: %s", ErrBadRequest, msg) }

// Subscribe validates r, registers it for sink and returns the cached last
// state of each matching run as replay events. Registering and taking the
// replay snapshot happen under one lock, so no event falls between them.
func (h *Hub) Subscribe(sink Sink, r SubRequest) (Subscription, []*event.Event, error) {
	s := &sub{sink: sink, repo: strings.ToLower(r.Repo)}
	if !event.ValidRepo(s.repo) {
		return Subscription{}, nil, badRequest("repo must be owner/name")
	}
	keys := 0
	if r.SHA != "" {
		keys++
		s.sha = strings.ToLower(r.SHA)
		if !hexRe.MatchString(s.sha) {
			return Subscription{}, nil, badRequest("sha must be 7 to 64 hex characters")
		}
	}
	if r.PR != 0 {
		keys++
		if r.PR < 1 {
			return Subscription{}, nil, badRequest("pr must be at least 1")
		}
		s.pr = r.PR
	}
	if r.Workflow != "" {
		keys++
		s.workflow = event.Sanitize(r.Workflow, event.WorkflowCap)
		if s.workflow == "" {
			return Subscription{}, nil, badRequest("workflow is empty after sanitizing")
		}
	}
	if keys != 1 {
		return Subscription{}, nil, badRequest("give exactly one of sha, pr, workflow")
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	now := h.now()
	switch {
	case r.ExpiresAt != nil:
		if !r.ExpiresAt.After(now) || r.ExpiresAt.Sub(now) > MaxTTLMinutes*time.Minute {
			return Subscription{}, nil, badRequest("expires_at must be in the future and at most 7 days away")
		}
		s.expires = r.ExpiresAt.UTC()
	case r.TTLMinutes == 0:
		s.expires = now.Add(DefaultTTL).UTC()
	case r.TTLMinutes < 1 || r.TTLMinutes > MaxTTLMinutes:
		return Subscription{}, nil, badRequest("ttl_minutes must be 1 to 10080")
	default:
		s.expires = now.Add(time.Duration(r.TTLMinutes) * time.Minute).UTC()
	}
	if len(h.subs[sink]) >= SubsPerConn {
		return Subscription{}, nil, fmt.Errorf("%w: at most %d per connection", ErrTooMany, SubsPerConn)
	}
	h.nextSub++
	s.id = "s" + strconv.Itoa(h.nextSub)
	s.created = now.UTC()
	h.subs[sink] = append(h.subs[sink], s)

	var replays []*event.Event
	for _, st := range h.sortedRuns(now) {
		if s.matches(st.ev, now) {
			c := st.ev.Clone()
			c.Replay = true
			c.SubIDs = []string{s.id}
			if !st.stuckAt.IsZero() && st.stuckNow() {
				// A stuck entry replays as stuck, measured to now, so a
				// subscriber that arrives after the notice still learns
				// of it (slice 4 spec section 5.2). If a later poll
				// moved updated_at without a transition, it replays as
				// an ordinary state until the threshold holds again.
				c.StuckS = st.stuckS(now)
				polled := st.polledAt
				c.PolledAt = &polled
			}
			c.Line = event.Line(c, now)
			replays = append(replays, c)
		}
	}
	// Runs are oldest first, so the most recent ReplayMax are the tail.
	if len(replays) > ReplayMax {
		replays = replays[len(replays)-ReplayMax:]
	}
	return s.describe(), replays, nil
}

func (s *sub) describe() Subscription {
	return Subscription{ID: s.id, Repo: s.repo, SHA: s.sha, PR: s.pr, Workflow: s.workflow, ExpiresAt: s.expires}
}

// sortedRuns returns live cached runs, oldest update first.
func (h *Hub) sortedRuns(now time.Time) []*runState {
	out := make([]*runState, 0, len(h.runs))
	for _, st := range h.runs {
		if now.Sub(st.seen) <= RunTTL {
			out = append(out, st)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i].ev, out[j].ev
		if !a.UpdatedAt.Equal(b.UpdatedAt) {
			return a.UpdatedAt.Before(b.UpdatedAt)
		}
		return a.RunID < b.RunID
	})
	return out
}

// Unsubscribe removes one of sink's subscriptions.
func (h *Hub) Unsubscribe(sink Sink, id string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	subs := h.subs[sink]
	for i, s := range subs {
		if s.id == id {
			h.subs[sink] = append(subs[:i:i], subs[i+1:]...)
			return true
		}
	}
	return false
}

// Drop removes every subscription of sink; call it when its connection
// closes.
func (h *Hub) Drop(sink Sink) {
	h.mu.Lock()
	delete(h.subs, sink)
	h.mu.Unlock()
}

// Sweep removes expired subscriptions and tells their sinks.
func (h *Hub) Sweep() {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := h.now()
	for sink, subs := range h.subs {
		kept := subs[:0]
		for _, s := range subs {
			if now.Before(s.expires) {
				kept = append(kept, s)
			} else {
				sink.Expire(s.id)
			}
		}
		h.subs[sink] = kept
	}
}

// RunInfo is the last known state of one run.
type RunInfo struct {
	RunID      int64     `json:"run_id"`
	Attempt    int64     `json:"attempt"`
	Workflow   string    `json:"workflow"`
	Action     string    `json:"action"`
	Conclusion *string   `json:"conclusion"`
	Status     string    `json:"status"`
	SHA        string    `json:"sha"`
	UpdatedAt  time.Time `json:"updated_at"`
	Age        string    `json:"age"`
	Line       string    `json:"line"`
	URL        string    `json:"url"`
}

// SubInfo is a subscription with the runs it currently matches.
type SubInfo struct {
	Subscription
	Runs []RunInfo `json:"runs"`
}

// List returns sink's subscriptions with their last known run states.
func (h *Hub) List(sink Sink) []SubInfo {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := h.now()
	runs := h.sortedRuns(now)
	out := []SubInfo{}
	for _, s := range h.subs[sink] {
		if !now.Before(s.expires) {
			continue
		}
		info := SubInfo{Subscription: s.describe(), Runs: []RunInfo{}}
		for _, st := range runs {
			e := st.ev
			if s.matches(e, now) {
				info.Runs = append(info.Runs, RunInfo{
					RunID: e.RunID, Attempt: e.Attempt, Workflow: e.Workflow,
					Action: e.Action, Conclusion: e.Conclusion, Status: e.Status,
					SHA: e.SHA, UpdatedAt: e.UpdatedAt, Age: event.Age(now.Sub(e.UpdatedAt)),
					Line: e.Line, URL: e.URL,
				})
			}
		}
		out = append(out, info)
	}
	return out
}

// Status is the receiver status that list and status report.
type Status struct {
	StartedAt      time.Time  `json:"started_at"`
	LastDeliveryAt *time.Time `json:"last_delivery_at"`
	LastPingAt     *time.Time `json:"last_ping_at"`
	// LastPingHookID is the hook_id in the body of the last ping whose
	// signature verified (slice 3 spec section 4.6). setup's verify step
	// matches it against the hook it pinged.
	LastPingHookID *int64            `json:"last_ping_hook_id"`
	Rejections     map[string]uint64 `json:"rejections"`
	Connections    int               `json:"connections"`
	Subscriptions  int               `json:"subscriptions"`
	CachedRuns     int               `json:"cached_runs"`
	// Persist reports the state file (slice 4 spec section 6). It is
	// absent from a slice 3 daemon, and older clients ignore it.
	Persist *PersistStatus `json:"persist,omitempty"`
	// Reconcile reports the poll path (slice 4 spec section 6). The
	// daemon always sets it, state off included, so its absence marks a
	// daemon older than slice 4.
	Reconcile *ReconcileStatus `json:"reconcile,omitempty"`
}

// Status returns receiver status and counters.
func (h *Hub) Status() Status {
	h.mu.Lock()
	defer h.mu.Unlock()
	st := Status{StartedAt: h.started, Rejections: map[string]uint64{}, CachedRuns: len(h.runs)}
	if !h.lastDel.IsZero() {
		t := h.lastDel
		st.LastDeliveryAt = &t
	}
	if !h.lastPing.IsZero() {
		t := h.lastPing
		st.LastPingAt = &t
		if h.pingHook > 0 {
			id := h.pingHook
			st.LastPingHookID = &id
		}
	}
	for _, n := range counterNames {
		st.Rejections[n] = h.counters[n]
	}
	if h.persist != nil {
		p := *h.persist
		if p.LastSaveAt != nil {
			t := *p.LastSaveAt
			p.LastSaveAt = &t
		}
		st.Persist = &p
	}
	st.Reconcile = h.reconcileStatus()
	st.Connections = len(h.subs)
	for _, subs := range h.subs {
		st.Subscriptions += len(subs)
	}
	return st
}

// Register adds sink with no subscriptions, so Status counts it.
func (h *Hub) Register(sink Sink) {
	h.mu.Lock()
	if _, ok := h.subs[sink]; !ok {
		h.subs[sink] = nil
	}
	h.mu.Unlock()
}

// Close closes every registered sink.
func (h *Hub) Close() {
	h.mu.Lock()
	sinks := make([]Sink, 0, len(h.subs))
	for s := range h.subs {
		sinks = append(sinks, s)
	}
	h.subs = map[Sink][]*sub{}
	h.mu.Unlock()
	for _, s := range sinks {
		s.Close()
	}
}
