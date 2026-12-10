// Package reconcile polls GitHub through gh for the runs agents are
// subscribed to, so a transition whose webhook never arrived still
// reaches them (slice 4 spec section 4). It reads the poll set from the
// hub, makes serial `gh api` GETs, and hands what it finds to the hub's
// poll path.
package reconcile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/ghapi"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
)

// Defaults from slice 4 spec section 10.
const (
	Interval      = 60 * time.Second
	CallsPerCycle = 20
	CycleDeadline = 45 * time.Second
	CallTimeout   = 10 * time.Second
	MaxStdout     = 256 << 10
	PageSize      = 30
	ETagMax       = 512
	BackoffBase   = 60 * time.Second
	BackoffCap    = time.Hour
	AuthRecheck   = 15 * time.Minute
	NotFoundPause = 15 * time.Minute
	NotFoundLimit = 3
	TimeoutLimit  = 3
	QuotaFloor    = 500
	ResetMargin   = 5 * time.Second
)

// States of section 4.6.
const (
	StateOff         = "off"
	StateNoGH        = "no_gh"
	StateIdle        = "idle"
	StateOK          = "ok"
	StateAuth        = "auth"
	StateRateLimited = "rate_limited"
	StateBackoff     = "backoff"
	StateTimeout     = "timeout"
)

// The jq projections keep only the fields event.FromRun reads, so a
// 30-run page stays far under MaxStdout.
const (
	runProjection    = `{id,name,display_title,head_branch,head_sha,event,status,conclusion,run_attempt,updated_at,pull_requests:[.pull_requests[]?|{number}],repository:{full_name:.repository.full_name}}`
	listProjection   = `[.workflow_runs[]?|` + runProjection + `]`
	commitProjection = `{sha:.sha}`
	pullProjection   = `{sha:.head.sha}`
)

var (
	etagRe    = regexp.MustCompile(`^(W/)?"[\x21\x23-\x7e]{1,128}"$`)
	fullSHARe = regexp.MustCompile(`^([0-9a-f]{40}|[0-9a-f]{64})$`)
)

// Config configures a Reconciler.
type Config struct {
	Hub *hub.Hub
	// GH is the absolute path of gh. The daemon never searches PATH.
	GH     string
	Runner sysexec.Runner
	// Environ is the daemon's environment; the child gets ghapi.Env of
	// it.
	Environ []string
	Log     *slog.Logger
	Now     func() time.Time

	// Tick replaces the Interval ticker (tests). CallTimeout, when
	// positive, replaces the per-call timeout (tests).
	Tick        <-chan time.Time
	CallTimeout time.Duration
	// AfterCycle, when set, runs after each cycle (tests).
	AfterCycle func()
}

// Reconciler is the poll loop. Run it with Run; stop it by cancelling
// Run's context and calling Stop.
type Reconciler struct {
	hub     *hub.Hub
	gh      string
	client  ghapi.Client
	log     *slog.Logger
	now     func() time.Time
	timeout time.Duration
	tick    <-chan time.Time
	after   func()

	// applyMu makes Stop a barrier: once it returns, no result is
	// applied to the hub.
	applyMu sync.Mutex
	stopped bool

	// The fields below are touched only by the goroutine running Run.
	state        string
	lastOK       time.Time
	lastError    string
	pausedUntil  time.Time
	pauseStreak  int
	authUntil    time.Time
	timeouts     int
	lastCallFail bool
	calls        uint64
	notModified  uint64
	cycles       int
	targets      map[string]*target
	etags        *etagCache
}

// target is the per-request state of one tracked run or selector.
type target struct {
	// lastCycle is the cycle that last polled the target (0: never), so
	// what a cycle left over goes first in the next one.
	lastCycle    int
	lastPolled   time.Time
	backoffUntil time.Time
	backoff      time.Duration
	notFound     int
	gone         bool
	// headSHA is a prefix selector's resolved SHA, or a pr selector's
	// last head SHA.
	headSHA string
}

// New returns a Reconciler and publishes its first state (idle, or no_gh
// when gh is not there), so status has a reconcile object from the start.
// It does not start polling.
func New(cfg Config) *Reconciler {
	log := cfg.Log
	if log == nil {
		log = slog.Default()
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	timeout := CallTimeout
	if cfg.CallTimeout > 0 {
		timeout = cfg.CallTimeout
	}
	r := &Reconciler{
		hub:     cfg.Hub,
		gh:      cfg.GH,
		client:  ghapi.Client{Runner: cfg.Runner, Path: cfg.GH, Env: ghapi.Env(cfg.Environ), MaxStdout: MaxStdout},
		log:     log,
		now:     now,
		timeout: timeout,
		tick:    cfg.Tick,
		after:   cfg.AfterCycle,
		targets: map[string]*target{},
		etags:   newETagCache(ETagMax),
	}
	r.check()
	r.report()
	return r
}

// Run polls every Interval until ctx ends. The first cycle runs one
// Interval after the start, like a new subscription's first poll.
func (r *Reconciler) Run(ctx context.Context) {
	tick := r.tick
	if tick == nil {
		t := time.NewTicker(Interval)
		defer t.Stop()
		tick = t.C
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick:
			r.Cycle(ctx)
			if r.after != nil {
				r.after()
			}
		}
	}
}

// Stop is called after Run's context is cancelled. Once it returns, no
// poll result reaches the hub, even from a gh call that outlives the
// cancel.
func (r *Reconciler) Stop() {
	r.applyMu.Lock()
	r.stopped = true
	r.applyMu.Unlock()
}

// apply runs f unless Stop has been called or ctx has ended.
func (r *Reconciler) apply(ctx context.Context, f func()) bool {
	r.applyMu.Lock()
	defer r.applyMu.Unlock()
	if r.stopped || ctx.Err() != nil {
		return false
	}
	f()
	return true
}

// check sets state no_gh when gh is missing or not executable, and leaves
// it once gh is back, as after an upgrade that briefly removed it.
func (r *Reconciler) check() bool {
	fi, err := os.Stat(r.gh)
	if err != nil || !fi.Mode().IsRegular() || fi.Mode().Perm()&0o111 == 0 {
		r.setState(StateNoGH)
		return false
	}
	if r.state == StateNoGH || r.state == "" {
		r.setState(StateIdle)
	}
	return true
}

func (r *Reconciler) setState(s string) {
	if s == r.state {
		return
	}
	if r.state != "" || s != StateIdle {
		r.log.Info("reconcile state changed", "from", orNone(r.state), "to", s)
	}
	r.state = s
}

func orNone(s string) string {
	if s == "" {
		return "none"
	}
	return s
}

func (r *Reconciler) report() {
	paused := r.pausedUntil
	if r.state == StateAuth {
		paused = r.authUntil
	}
	if !paused.After(r.now()) {
		paused = time.Time{}
	}
	r.hub.SetReconcile(hub.ReconcileReport{
		State: r.state, LastOKAt: r.lastOK, PausedUntil: paused, LastError: r.lastError,
		Calls: r.calls, NotModified: r.notModified,
	})
}

// work is one unit of a cycle: a tracked run, a sha or pr selector, or
// the workflow selectors of one repo.
type work struct {
	key  string
	run  *hub.TrackedRun
	sel  *hub.Selector
	wf   []hub.Selector
	repo string
}

// Cycle runs one poll cycle (sections 4.2 to 4.5).
func (r *Reconciler) Cycle(ctx context.Context) {
	defer r.report()
	if !r.check() {
		return
	}
	now := r.now()
	ps := r.hub.PollSet()
	items := r.plan(ps)
	if ps.Empty() {
		r.setState(StateIdle)
		return
	}
	if now.Before(r.pausedUntil) {
		r.setState(StateRateLimited)
		return
	}
	authCheck := r.state == StateAuth
	if authCheck && now.Before(r.authUntil) {
		return
	}

	r.cycles++
	deadline := now.Add(CycleDeadline)
	budget := &budget{left: CallsPerCycle}
	if authCheck {
		budget.left = 1
	}
	before := r.calls
	for _, it := range items {
		if budget.left <= 0 || !r.now().Before(deadline) || ctx.Err() != nil {
			break
		}
		t := r.targets[it.key]
		if r.now().Before(t.backoffUntil) {
			continue
		}
		prevCycle, prevPolled := t.lastCycle, t.lastPolled
		t.lastCycle, t.lastPolled = r.cycles, r.now()
		stop, cut := r.do(ctx, it, t, budget, deadline)
		if cut {
			// Its head_sha query did not run: it stays as overdue as it
			// was, so it goes first in the next cycle.
			t.lastCycle, t.lastPolled = prevCycle, prevPolled
		}
		if stop {
			break
		}
	}
	if ctx.Err() != nil {
		return
	}
	if r.calls == before {
		return // every target is backing off; the state stands
	}
	if authCheck && r.state == StateAuth {
		// The probe did not clear auth, whatever it got back: wait the
		// full recheck interval before the next one.
		r.authUntil = r.now().Add(AuthRecheck)
	}
	switch {
	case r.state == StateAuth || r.state == StateRateLimited && r.now().Before(r.pausedUntil):
	case r.timeouts >= TimeoutLimit:
		r.setState(StateTimeout)
	case r.lastCallFail:
		r.setState(StateBackoff)
	default:
		r.setState(StateOK)
	}
	if r.state != StateOK {
		return // no stuck notice while polls fail (slice 4 spec section 5.1)
	}
	var res hub.StuckResult
	if r.apply(ctx, func() { res = r.hub.FireStuck(now) }) && (res.Fired > 0 || res.Unwatched > 0) {
		r.log.Info("runs unchanged past the stuck threshold", "fired", res.Fired, "deferred", res.Deferred, "unwatched", res.Unwatched)
	}
}

// plan orders this cycle's work (section 4.3): what earlier cycles left
// over first, oldest first; within the same cycle, tracked runs before
// selectors, each least recently polled first. It forgets targets that
// left the poll set.
func (r *Reconciler) plan(ps hub.PollSet) []work {
	var runs, sels []work
	keep := map[string]bool{}
	for i := range ps.Runs {
		w := work{key: "run " + ps.Runs[i].Key(), run: &ps.Runs[i], repo: ps.Runs[i].Repo}
		keep[w.key] = true
		if t := r.target(w.key); !t.gone {
			runs = append(runs, w)
		}
	}
	byRepo := map[string][]hub.Selector{}
	for i := range ps.Selectors {
		s := ps.Selectors[i]
		if s.Workflow != "" {
			byRepo[s.Repo] = append(byRepo[s.Repo], s)
			continue
		}
		w := work{key: "sel " + s.Key(), sel: &ps.Selectors[i], repo: s.Repo}
		keep[w.key] = true
		r.target(w.key)
		sels = append(sels, w)
	}
	for repo, wf := range byRepo {
		w := work{key: "workflows " + repo, wf: wf, repo: repo}
		keep[w.key] = true
		r.target(w.key)
		sels = append(sels, w)
	}
	for k := range r.targets {
		if !keep[k] {
			delete(r.targets, k)
		}
	}
	items := append(runs, sels...)
	sort.SliceStable(items, func(i, j int) bool {
		a, b := r.targets[items[i].key], r.targets[items[j].key]
		if a.lastCycle != b.lastCycle {
			return a.lastCycle < b.lastCycle
		}
		if ai, bi := items[i].run != nil, items[j].run != nil; ai != bi {
			return ai
		}
		if !a.lastPolled.Equal(b.lastPolled) {
			return a.lastPolled.Before(b.lastPolled)
		}
		return items[i].key < items[j].key
	})
	return items
}

func (r *Reconciler) target(key string) *target {
	t, ok := r.targets[key]
	if !ok {
		t = &target{}
		r.targets[key] = t
	}
	return t
}

type budget struct{ left int }

// do polls one unit of work. It reports whether the cycle must stop, and
// whether the budget, the deadline or a stop cut a selector off between
// its lookup and its head_sha query.
func (r *Reconciler) do(ctx context.Context, it work, t *target, b *budget, deadline time.Time) (stop, cut bool) {
	switch {
	case it.run != nil:
		path := fmt.Sprintf("repos/%s/actions/runs/%d", it.run.Repo, it.run.RunID)
		out := r.call(ctx, b, t, path, runProjection, "", true)
		switch out.kind {
		case outOK:
			t.notFound = 0
			complete, invalid := r.applyRuns(ctx, it.repo, []json.RawMessage{out.body}, hub.Found{})
			if invalid > 0 {
				r.fail(t, "bad output", reply{detail: "unexpected run body"})
				return out.stop, false
			}
			if complete {
				r.store(path, "", out.etag)
			}
		case outNotModified:
			t.notFound = 0
			r.apply(ctx, func() { r.hub.PolledUnchanged(it.run.Repo, it.run.RunID) })
		case outNotFound:
			t.notFound++
			if t.notFound >= NotFoundLimit {
				t.gone = true
				r.log.Info("reconcile stopped polling a run GitHub no longer has", "repo", it.run.Repo, "run_id", it.run.RunID)
			}
		}
		return out.stop, false

	case it.sel != nil && it.sel.PR != 0:
		path := fmt.Sprintf("repos/%s/pulls/%d", it.repo, it.sel.PR)
		out := r.call(ctx, b, t, path, pullProjection, "", t.headSHA != "")
		switch out.kind {
		case outOK:
			sha, ok := decodeSHA(out.body)
			if !ok {
				r.fail(t, "bad output", reply{detail: "unexpected pull request body"})
				return out.stop, false
			}
			r.store(path, "", out.etag)
			t.headSHA = sha
		case outNotModified:
		case outNotFound:
			t.backoffUntil = r.now().Add(NotFoundPause)
			return out.stop, false
		default:
			return out.stop, false
		}
		if out.stop || t.headSHA == "" || b.left <= 0 || !r.now().Before(deadline) {
			return out.stop, true
		}
		return r.headSHA(ctx, b, t, it, t.headSHA), false

	case it.sel != nil:
		sha := it.sel.SHA
		if !fullSHARe.MatchString(sha) {
			if t.headSHA == "" {
				path := fmt.Sprintf("repos/%s/commits/%s", it.repo, sha)
				out := r.call(ctx, b, t, path, commitProjection, "", false)
				switch out.kind {
				case outOK:
					full, ok := decodeSHA(out.body)
					if !ok || !strings.HasPrefix(full, sha) {
						r.fail(t, "bad output", reply{detail: "commit does not match the prefix"})
						return out.stop, false
					}
					t.headSHA = full
				case outNotFound:
					t.backoffUntil = r.now().Add(NotFoundPause)
					return out.stop, false
				default:
					return out.stop, false
				}
				if out.stop || b.left <= 0 || !r.now().Before(deadline) {
					return out.stop, true
				}
			}
			sha = t.headSHA
		}
		return r.headSHA(ctx, b, t, it, sha), false

	default:
		path := fmt.Sprintf("repos/%s/actions/runs?per_page=%d", it.repo, PageSize)
		names := make([]string, len(it.wf))
		for i, s := range it.wf {
			names[i] = s.Workflow
		}
		sort.Strings(names)
		sig := strings.Join(names, "\x00")
		out := r.call(ctx, b, t, path, listProjection, sig, true)
		if out.kind == outOK {
			list, ok := decodeList(out.body)
			if !ok {
				r.fail(t, "bad output", reply{detail: "unexpected run list body"})
				return out.stop, false
			}
			complete := true
			for i := range it.wf {
				var mine []json.RawMessage
				for _, raw := range list {
					if runName(raw) == it.wf[i].Workflow {
						mine = append(mine, raw)
					}
				}
				if ok, _ := r.applyRuns(ctx, it.repo, mine, hub.Found{Selector: &it.wf[i]}); !ok {
					complete = false
				}
			}
			if complete {
				r.store(path, sig, out.etag)
			}
		} else if out.kind == outNotFound {
			t.backoffUntil = r.now().Add(NotFoundPause)
		}
		return out.stop, false
	}
}

// headSHA runs the head_sha query of a sha or pr selector.
func (r *Reconciler) headSHA(ctx context.Context, b *budget, t *target, it work, sha string) bool {
	path := fmt.Sprintf("repos/%s/actions/runs?head_sha=%s&per_page=%d", it.repo, sha, PageSize)
	sig := it.sel.Key()
	out := r.call(ctx, b, t, path, listProjection, sig, true)
	switch out.kind {
	case outOK:
		list, ok := decodeList(out.body)
		if !ok {
			r.fail(t, "bad output", reply{detail: "unexpected run list body"})
			return out.stop
		}
		if ok, _ := r.applyRuns(ctx, it.repo, list, hub.Found{Selector: it.sel}); ok {
			r.store(path, sig, out.etag)
		}
	case outNotFound:
		t.backoffUntil = r.now().Add(NotFoundPause)
	}
	return out.stop
}

// applyRuns builds events from raw runs and hands them to the hub. It
// reports whether every run was taken, which is when the response's ETag
// may be kept: a run the per-selector cap left behind must be fetched
// again, not answered by a 304. invalid counts the runs FromRun refused.
func (r *Reconciler) applyRuns(ctx context.Context, repo string, raws []json.RawMessage, f hub.Found) (complete bool, invalid int) {
	evs := make([]*event.Event, 0, len(raws))
	for _, raw := range raws {
		e, err := event.FromRun(repo, raw, nil)
		if err != nil {
			invalid++
			r.apply(ctx, func() { r.hub.Count(hub.CountInvalid) })
			continue
		}
		evs = append(evs, e)
	}
	var res hub.PollResult
	if !r.apply(ctx, func() { res = r.hub.ApplyPolled(evs, f) }) {
		return false, invalid
	}
	if res.Recovered > 0 || res.Added > 0 {
		r.log.Info("reconcile found transitions no webhook delivered", "repo", repo, "recovered", res.Recovered, "added", res.Added)
	}
	return res.Deferred == 0, invalid
}

// outcome kinds of one call.
const (
	outOK = iota + 1
	outNotModified
	outNotFound
	outFailed
)

type outcome struct {
	kind int
	body []byte
	etag string
	// stop ends the cycle: a pause, an auth failure or shutdown.
	stop bool
}

// call makes one request. conditional allows If-None-Match from the ETag
// cache under sig. A 200's valid ETag comes back in the outcome; the
// caller stores it once the response is fully applied.
func (r *Reconciler) call(ctx context.Context, b *budget, t *target, path, jq, sig string, conditional bool) outcome {
	b.left--
	req := ghapi.Request{Method: http.MethodGet, Path: path, JQ: jq}
	if conditional {
		if tag, ok := r.etags.get(path, sig); ok {
			req.Headers = []string{"If-None-Match: " + tag}
		}
	}
	cctx, cancel := context.WithTimeout(ctx, r.timeout)
	rep, err := r.client.Do(cctx, req)
	cancel()
	if ctx.Err() != nil {
		return outcome{stop: true} // shutdown: discard whatever came back
	}
	r.calls++
	if err != nil {
		switch {
		case errors.Is(err, context.DeadlineExceeded):
			r.timeouts++
			r.fail(t, "timeout", reply{exit: -1, detail: "gh did not finish within " + r.timeout.String()})
		case errors.Is(err, ghapi.ErrTooLarge):
			r.timeouts = 0
			r.fail(t, "bad output", reply{exit: rep.ExitCode, stderr: rep.Stderr, detail: err.Error()})
		default:
			r.timeouts = 0
			var ns *ghapi.NoStatusError
			if errors.As(err, &ns) {
				r.fail(t, "exit "+strconv.Itoa(ns.ExitCode), reply{exit: ns.ExitCode, stderr: ns.Stderr})
			} else {
				// gh could not be started; sysexec's error names the path.
				r.fail(t, "exit -1", reply{exit: -1, detail: err.Error()})
			}
		}
		return outcome{kind: outFailed}
	}
	r.timeouts = 0
	remaining, hasRemaining := headerInt(rep.Header, "X-Ratelimit-Remaining")
	reset, hasReset := headerInt(rep.Header, "X-Ratelimit-Reset")
	info := reply{exit: rep.ExitCode, status: rep.Status, remaining: remaining, reset: reset, stderr: rep.Stderr}

	switch {
	case rep.Status == http.StatusOK || rep.Status == http.StatusNotModified:
		r.lastOK = r.now()
		r.lastCallFail = false
		t.backoff, t.backoffUntil = 0, time.Time{}
		if r.state == StateAuth {
			r.setState(StateOK)
		}
		out := outcome{kind: outOK, body: rep.Body}
		if rep.Status == http.StatusNotModified {
			r.notModified++
			out.kind = outNotModified
		} else if tag := rep.Header.Get("Etag"); etagRe.MatchString(tag) {
			out.etag = tag
		}
		if hasRemaining && remaining < QuotaFloor && hasReset {
			until := time.Unix(reset, 0)
			if now := r.now(); until.After(now) {
				r.pauseStreak = 0
			} else {
				// A reset already past is no reset: back off and double.
				until = now.Add(doubling(r.pauseStreak))
				r.pauseStreak++
			}
			r.pause(until, "quota under the floor", info)
			out.stop = true
		} else {
			r.pauseStreak = 0
		}
		return out

	case rep.Status == http.StatusUnauthorized:
		r.lastError = "http 401"
		r.lastCallFail = true
		r.authUntil = r.now().Add(AuthRecheck)
		r.setState(StateAuth)
		r.logCall("reconcile call failed", "http 401", info)
		return outcome{kind: outFailed, stop: true}

	case rep.Status == http.StatusForbidden || rep.Status == http.StatusTooManyRequests:
		r.lastError = "http " + strconv.Itoa(rep.Status)
		r.lastCallFail = true
		now := r.now()
		var until time.Time
		if ra, ok := headerInt(rep.Header, "Retry-After"); ok {
			until = now.Add(clamp(time.Duration(ra)*time.Second, BackoffBase, BackoffCap))
		} else if hasRemaining && remaining == 0 && hasReset && time.Unix(reset, 0).Add(ResetMargin).After(now) {
			until = time.Unix(reset, 0).Add(ResetMargin)
		} else {
			// Neither header, or a reset already past: double.
			until = now.Add(doubling(r.pauseStreak))
			r.pauseStreak++
		}
		r.pause(until, "rate limited", info)
		return outcome{kind: outFailed, stop: true}

	case rep.Status == http.StatusNotFound:
		// Not a failure of the reconciler: the state and last_error stand.
		r.logCall("reconcile target not found", "http 404", info)
		return outcome{kind: outNotFound}

	default:
		r.fail(t, "http "+strconv.Itoa(rep.Status), info)
		return outcome{kind: outFailed}
	}
}

// reply is what a log line may say about a call: never raw headers, and
// stderr only as its sanitized first line.
type reply struct {
	exit, status     int
	remaining, reset int64
	stderr           []byte
	detail           string
}

// pause stops all polling until the given time, at most BackoffCap away.
func (r *Reconciler) pause(until time.Time, why string, info reply) {
	now := r.now()
	if until.Sub(now) > BackoffCap {
		until = now.Add(BackoffCap)
	}
	r.pausedUntil = until
	r.setState(StateRateLimited)
	r.logCall("reconcile paused: "+why, r.lastError, info, "until", until.UTC().Format(time.RFC3339))
}

// fail records a failed call and backs its target off, 60 s doubling to
// an hour.
func (r *Reconciler) fail(t *target, lastErr string, info reply) {
	r.lastError = lastErr
	r.lastCallFail = true
	t.backoff = min(max(t.backoff*2, BackoffBase), BackoffCap)
	t.backoffUntil = r.now().Add(t.backoff)
	r.logCall("reconcile call failed", lastErr, info, "retry_in", t.backoff.String())
}

func (r *Reconciler) logCall(msg, lastErr string, info reply, extra ...any) {
	args := []any{"error", lastErr, "exit", info.exit, "http", info.status,
		"remaining", info.remaining, "reset", info.reset,
		"stderr", ghapi.FirstLine(info.stderr, ghapi.MaxText)}
	if info.detail != "" {
		args = append(args, "detail", ghapi.FirstLine([]byte(info.detail), ghapi.MaxText))
	}
	r.log.Warn(msg, append(args, extra...)...)
}

func (r *Reconciler) store(path, sig, tag string) {
	if tag != "" {
		r.etags.put(path, sig, tag)
	}
}

func doubling(n int) time.Duration {
	d := BackoffBase
	for range n {
		d *= 2
		if d >= BackoffCap {
			return BackoffCap
		}
	}
	return d
}

func clamp(d, lo, hi time.Duration) time.Duration { return min(max(d, lo), hi) }

func headerInt(h http.Header, k string) (int64, bool) {
	v := h.Get(k)
	if v == "" {
		return 0, false
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	return n, err == nil && n >= 0
}

func decodeSHA(b []byte) (string, bool) {
	var v struct {
		SHA string `json:"sha"`
	}
	if json.Unmarshal(b, &v) != nil || !fullSHARe.MatchString(v.SHA) {
		return "", false
	}
	return v.SHA, true
}

func decodeList(b []byte) ([]json.RawMessage, bool) {
	var list []json.RawMessage
	if json.Unmarshal(b, &list) != nil {
		return nil, false
	}
	return list, true
}

// runName is a raw run's workflow name, sanitized as the event and the
// subscription are, so the two compare.
func runName(raw json.RawMessage) string {
	var v struct {
		Name string `json:"name"`
	}
	json.Unmarshal(raw, &v)
	return event.Sanitize(v.Name, event.WorkflowCap)
}
