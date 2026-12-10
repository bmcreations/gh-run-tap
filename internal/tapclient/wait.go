package tapclient

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
)

// Wait defaults and bounds (Slice 2 spec section 10).
const (
	WaitTimeout    = 55 * time.Second
	WaitTimeoutMin = time.Second
	WaitTimeoutMax = time.Hour
	SettleWindow   = 10 * time.Second
	WaitRuns       = 64
)

// Until values.
const (
	UntilSettled   = "settled"
	UntilCompleted = "completed"
	UntilChange    = "change"
)

// Outcomes and reasons.
const (
	OutcomeMatched   = "matched"
	OutcomeTimeout   = "timeout"
	OutcomeCancelled = "cancelled"
	ReasonRed        = "red"
)

// ErrBadWait wraps an until or timeout value out of range. It is a usage
// error, like ErrBadKey and ErrBadCursor.
var ErrBadWait = errors.New("bad wait request")

// WaitRequest is one wait call.
type WaitRequest struct {
	Key     Key
	Until   string        // "" means settled
	Timeout time.Duration // 0 means WaitTimeout
	After   string        // a cursor from an earlier result, or ""
	// Settle overrides SettleWindow. Tests only.
	Settle time.Duration
}

// WaitResult is the wait tool's structured result and the CLI's --json
// object (Slice 2 spec section 5.2).
type WaitResult struct {
	Outcome       string     `json:"outcome"`
	Reason        string     `json:"reason,omitempty"`
	Changed       []RunState `json:"changed"`
	Runs          []RunState `json:"runs"`
	RunsOmitted   int        `json:"runs_omitted"`
	Pending       int        `json:"pending"`
	Stuck         int        `json:"stuck"`
	Red           int        `json:"red"`
	Replay        bool       `json:"replay"`
	Gap           bool       `json:"gap"`
	Daemon        string     `json:"daemon"`
	WaitedSeconds int        `json:"waited_seconds"`
	Cursor        string     `json:"cursor"`
	Note          string     `json:"note,omitempty"`
	Next          string     `json:"next"`
}

// Validate checks r and returns it with defaults applied.
func (r WaitRequest) Validate() (WaitRequest, error) {
	if err := r.Key.Validate(); err != nil {
		return r, err
	}
	switch r.Until {
	case "":
		r.Until = UntilSettled
	case UntilSettled, UntilCompleted, UntilChange:
	default:
		return r, fmt.Errorf("%w: until must be settled, completed or change", ErrBadWait)
	}
	if r.Timeout == 0 {
		r.Timeout = WaitTimeout
	}
	if r.Timeout < WaitTimeoutMin || r.Timeout > WaitTimeoutMax {
		return r, fmt.Errorf("%w: timeout must be 1s to 1h", ErrBadWait)
	}
	if r.Settle <= 0 {
		r.Settle = SettleWindow
	}
	if _, err := parseCursor(r.After); err != nil {
		return r, err
	}
	return r, nil
}

// waitTTL is the timeout plus one minute, rounded up to whole minutes, so a
// crashed caller cannot leave a subscription for a day.
func waitTTL(timeout time.Duration) int {
	return int((timeout + time.Minute + time.Minute - 1) / time.Minute)
}

// Wait subscribes with a private sink, evaluates r.Until over the runs it
// learns of, and returns on a match, at the timeout, or when ctx ends. Its
// subscription is always removed before it returns, under a fresh
// deadline. An error is returned only for a bad request, an unreachable
// daemon or a refused subscription; a cancelled call is a result.
func Wait(ctx context.Context, s *Session, r WaitRequest) (WaitResult, error) {
	r, err := r.Validate()
	if err != nil {
		return WaitResult{}, err
	}
	cur, _ := parseCursor(r.After)
	start := time.Now()
	w := &waiter{req: r, cur: cur, runs: map[string]*known{}}
	sink := &waitSink{signal: make(chan struct{}, 1)}
	sub, err := s.Subscribe(ctx, r.Key, SubOptions{TTLMinutes: waitTTL(r.Timeout), Sink: sink})
	if err != nil {
		if ctx.Err() != nil {
			return w.result(s, OutcomeCancelled, "", start, sink), nil
		}
		return WaitResult{}, err
	}
	defer s.Unsubscribe(context.Background(), sub.ID)
	w.note = event.Sanitize(sub.Note, LineCap)
	for _, e := range sub.Replays {
		w.apply(e, true, start)
	}

	timeout := time.NewTimer(r.Timeout - time.Since(start))
	defer timeout.Stop()
	for {
		now := time.Now()
		for _, it := range sink.take() {
			w.apply(it, false, now)
		}
		if reason, ok := w.match(now); ok {
			return w.result(s, OutcomeMatched, reason, start, sink), nil
		}
		var settle <-chan time.Time
		var st *time.Timer
		if d, ok := w.settleIn(now); ok {
			st = time.NewTimer(d)
			settle = st.C
		}
		stop := func() {
			if st != nil {
				st.Stop()
			}
		}
		select {
		case <-sink.signal:
			stop()
		case <-settle:
		case <-timeout.C:
			stop()
			for _, it := range sink.take() {
				w.apply(it, false, time.Now())
			}
			return w.result(s, OutcomeTimeout, "", start, sink), nil
		case <-ctx.Done():
			stop()
			return w.result(s, OutcomeCancelled, "", start, sink), nil
		}
	}
}

// waitSink collects what the private subscription delivers. It never
// blocks the session.
type waitSink struct {
	mu     sync.Mutex
	items  []*event.Event
	gap    bool
	signal chan struct{}
}

func (k *waitSink) Run(e *event.Event, replay bool) {
	k.mu.Lock()
	k.items = append(k.items, e)
	k.mu.Unlock()
	k.poke()
}

func (k *waitSink) Gap(int) {
	k.mu.Lock()
	k.gap = true
	k.mu.Unlock()
	k.poke()
}

func (k *waitSink) Down() { k.Gap(0) }

func (k *waitSink) Expired() { k.poke() }

func (k *waitSink) poke() {
	select {
	case k.signal <- struct{}{}:
	default:
	}
}

func (k *waitSink) take() []*event.Event {
	k.mu.Lock()
	defer k.mu.Unlock()
	items := k.items
	k.items = nil
	return items
}

func (k *waitSink) hadGap() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.gap
}

// known is the latest state of one run.
type known struct {
	e      *event.Event
	mark   runMark
	isNew  bool
	cached bool // learned from the subscribe replay
}

type waiter struct {
	req         WaitRequest
	cur         cursor
	runs        map[string]*known
	lastArrival time.Time
	note        string
}

// apply records e when it is newer than the run's known state. A replay
// after a reconnect goes through the same check, so it never repeats a
// state. arrival feeds the settle window.
func (w *waiter) apply(e *event.Event, cached bool, arrival time.Time) {
	key, m := runKey(e), markOf(e)
	if prev, ok := w.runs[key]; ok && !prev.mark.less(m) {
		if prev.mark == m && (e.StuckS > 0 || (e.Replay && prev.e.StuckS > 0)) {
			// A stuck notice updates the run in place: it is not new and
			// does not restart the settle window (slice 4 spec 5.4). Only
			// the stuck fields move, so the known state keeps its own
			// replay flag and the line is rebuilt from it. A plain replay
			// of the same state after a reconnect means the daemon no
			// longer reports it stuck, so the stuck fields clear.
			c := prev.e.Clone()
			c.StuckS = e.StuckS
			c.PolledAt = e.PolledAt
			c.Line = event.Line(c, arrival)
			prev.e = c
		}
		return
	}
	w.runs[key] = &known{e: e, mark: m, isNew: w.cur.isNew(e.RunID, m, e.UpdatedAt), cached: cached}
	if arrival.After(w.lastArrival) {
		w.lastArrival = arrival
	}
}

func (k *known) completed() bool { return k.e.Action == "completed" }
func (k *known) red() bool       { return Red(k.e.Action, k.e.Conclusion) }

// match evaluates the condition. Zero known runs never match.
func (w *waiter) match(now time.Time) (string, bool) {
	anyNew, allDone := false, true
	for _, k := range w.runs {
		switch w.req.Until {
		case UntilChange:
			if k.isNew {
				return UntilChange, true
			}
		case UntilCompleted:
			if k.isNew && k.completed() {
				return UntilCompleted, true
			}
		default:
			if k.isNew && k.red() {
				return ReasonRed, true
			}
		}
		anyNew = anyNew || k.isNew
		allDone = allDone && k.completed()
	}
	if w.req.Until == UntilSettled && anyNew && allDone && len(w.runs) > 0 &&
		!now.Before(w.lastArrival.Add(w.req.Settle)) {
		return UntilSettled, true
	}
	return "", false
}

// settleIn is how long until a settled match could fire, when every known
// run is completed and one is new.
func (w *waiter) settleIn(now time.Time) (time.Duration, bool) {
	if w.req.Until != UntilSettled || len(w.runs) == 0 {
		return 0, false
	}
	anyNew := false
	for _, k := range w.runs {
		if !k.completed() {
			return 0, false
		}
		anyNew = anyNew || k.isNew
	}
	if !anyNew {
		return 0, false
	}
	d := w.lastArrival.Add(w.req.Settle).Sub(now)
	if d < 0 {
		d = 0
	}
	return d, true
}

// sorted returns the known runs, oldest updated_at first.
func (w *waiter) sorted() []*known {
	out := make([]*known, 0, len(w.runs))
	for _, k := range w.runs {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i].e, out[j].e
		if !a.UpdatedAt.Equal(b.UpdatedAt) {
			return a.UpdatedAt.Before(b.UpdatedAt)
		}
		return a.RunID < b.RunID
	})
	return out
}

func (w *waiter) result(s *Session, outcome, reason string, start time.Time, sink *waitSink) WaitResult {
	now := s.opts.Now()
	res := WaitResult{
		Outcome: outcome, Reason: reason, Changed: []RunState{}, Runs: []RunState{},
		Gap: sink.hadGap(), Daemon: "unreachable", Note: w.note,
		WaitedSeconds: int(time.Since(start) / time.Second),
	}
	if s.Connected() {
		res.Daemon = "connected"
	}
	all := w.sorted()
	var crs []cursorRun
	firstRed := int64(0)
	allCached := true
	for _, k := range all {
		if !k.completed() {
			res.Pending++
			if k.e.StuckS > 0 {
				res.Stuck++
			}
		}
		if k.red() {
			res.Red++
		}
		crs = append(crs, cursorRun{runID: k.e.RunID, mark: k.mark, updatedAt: k.e.UpdatedAt})
		if outcome != OutcomeMatched || !k.isNew {
			continue
		}
		in := false
		switch reason {
		case UntilCompleted:
			in = k.completed()
		case ReasonRed:
			in = k.red()
		default:
			in = true
		}
		if in {
			res.Changed = append(res.Changed, State(k.e, now, k.cached))
			allCached = allCached && k.cached
			if k.red() && firstRed == 0 {
				firstRed = k.e.RunID
			}
		}
	}
	res.Replay = len(res.Changed) > 0 && allCached
	if len(all) > WaitRuns {
		res.RunsOmitted = len(all) - WaitRuns
		all = all[len(all)-WaitRuns:]
	}
	for _, k := range all {
		res.Runs = append(res.Runs, State(k.e, now, k.cached))
	}
	res.Cursor = newCursor(crs, w.cur).encode()
	res.Next = w.next(res, firstRed)
	return res
}

// nothingOutstanding ends a hint when every known run has completed, so
// the caller does not wait on a cursor that already covers them all.
const nothingOutstanding = "Every run the daemon has seen for this key has completed; nothing is outstanding."

// next is fixed text filled with validated values only.
func (w *waiter) next(res WaitResult, firstRed int64) string {
	again := " Call wait again with after set to cursor"
	switch res.Outcome {
	case OutcomeCancelled:
		return "The wait was cancelled before a match."
	case OutcomeTimeout:
		switch {
		case len(res.Runs) == 0:
			hint := "`gh run list`"
			if w.req.Key.SHA != "" {
				hint = "`gh run list --commit " + w.req.Key.SHA + "`"
			}
			return "No run for this key has reached the daemon. Call list and check receiver.last_delivery_at to see whether webhooks arrive, and fall back to " + hint + "."
		case res.Stuck > 0:
			return strconv.Itoa(res.Pending) + " run(s) not completed yet, " + strconv.Itoa(res.Stuck) + " unchanged for over the stuck threshold; timeout means not yet, not failure." + again + "."
		case res.Pending > 0:
			return strconv.Itoa(res.Pending) + " run(s) not completed yet; timeout means not yet, not failure." + again + "."
		default:
			return "No new run state before the timeout. " + nothingOutstanding
		}
	}
	switch res.Reason {
	case ReasonRed:
		failed := "A run failed. Read its log with `gh run view " + strconv.FormatInt(firstRed, 10) + " --log-failed`."
		if res.Pending == 0 {
			return failed + " " + nothingOutstanding
		}
		return failed + again + " for the other runs."
	case UntilSettled:
		return "Every run the daemon has seen for this key has completed. Runs GitHub has not yet requested are not visible here." + again + " to catch late ones."
	case UntilCompleted:
		return "A run completed." + again + " for the next one."
	default:
		return "A run changed state." + again + " for the next change."
	}
}
