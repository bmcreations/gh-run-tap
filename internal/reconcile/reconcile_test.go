package reconcile

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/ghapi"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

func TestMain(m *testing.M) { os.Exit(testkit.Main(m)) }

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time      { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) add(d time.Duration) { c.mu.Lock(); c.t = c.t.Add(d); c.mu.Unlock() }

type sink struct {
	mu  sync.Mutex
	got []*event.Event
}

func (s *sink) Deliver(e *event.Event) { s.mu.Lock(); s.got = append(s.got, e); s.mu.Unlock() }
func (s *sink) Expire(string)          {}
func (s *sink) Close()                 {}

func (s *sink) events() []*event.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*event.Event(nil), s.got...)
}

// fakeGH is a Runner that answers from a function and records every call.
// It fails the test if two calls overlap.
type fakeGH struct {
	t       *testing.T
	mu      sync.Mutex
	calls   []sysexec.Cmd
	running int
	overlap bool
	clock   *clock
	// step advances the clock on every call.
	step   time.Duration
	answer func(ctx context.Context, c sysexec.Cmd) (sysexec.Result, error)
}

func (f *fakeGH) Run(ctx context.Context, c sysexec.Cmd) (sysexec.Result, error) {
	f.mu.Lock()
	f.calls = append(f.calls, c)
	f.running++
	if f.running > 1 {
		f.overlap = true
	}
	f.mu.Unlock()
	defer func() { f.mu.Lock(); f.running--; f.mu.Unlock() }()
	if f.step > 0 {
		f.clock.add(f.step)
	}
	if f.answer == nil {
		return reply200(`[]`, nil), nil
	}
	return f.answer(ctx, c)
}

func (f *fakeGH) paths() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, c := range f.calls {
		out = append(out, c.Args[len(c.Args)-1])
	}
	return out
}

func (f *fakeGH) n() int { f.mu.Lock(); defer f.mu.Unlock(); return len(f.calls) }

// ifNoneMatch is the If-None-Match header of call i, or "".
func (f *fakeGH) ifNoneMatch(i int) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	args := f.calls[i].Args
	for j := range args {
		if args[j] == "-H" && strings.HasPrefix(args[j+1], "If-None-Match: ") {
			return strings.TrimPrefix(args[j+1], "If-None-Match: ")
		}
	}
	return ""
}

func pathOf(c sysexec.Cmd) string { return c.Args[len(c.Args)-1] }

// response is what gh --include prints: a status line, headers, a blank
// line and the body. gh exits 1 for anything but 2xx.
func response(status int, header map[string]string, body string) sysexec.Result {
	var b strings.Builder
	fmt.Fprintf(&b, "HTTP/2.0 %d %s\r\n", status, strconv.Itoa(status))
	for k, v := range header {
		fmt.Fprintf(&b, "%s: %s\r\n", k, v)
	}
	b.WriteString("\r\n")
	b.WriteString(body)
	res := sysexec.Result{Stdout: []byte(b.String())}
	if status < 200 || status > 299 {
		res.ExitCode = 1
		res.Stderr = []byte(fmt.Sprintf("gh: HTTP %d\n", status))
	}
	return res
}

func reply200(body string, header map[string]string) sysexec.Result {
	if header == nil {
		header = map[string]string{}
	}
	if _, ok := header["X-Ratelimit-Remaining"]; !ok {
		header["X-Ratelimit-Remaining"] = "4999"
	}
	return response(200, header, body)
}

// runJSON is one run in the reconciler's projection, from the completed
// fixture, with the given status and updated_at.
func runJSON(t *testing.T, status string, updated time.Time, mutate func(map[string]any)) string {
	t.Helper()
	return string(testkit.RESTRun(t, testkit.Fixture(t, "completed.payload.json"), func(r map[string]any) {
		r["status"] = status
		if status != "completed" {
			r["conclusion"] = nil
		}
		r["updated_at"] = updated.UTC().Format(time.RFC3339)
		if mutate != nil {
			mutate(r)
		}
	}))
}

// fakeGHPath is an executable file standing in for gh; the fake runner
// never runs it, but check stats it.
func fakeGHPath(t *testing.T, script string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "gh")
	if script == "" {
		script = "#!/bin/sh\nexit 0\n"
	}
	if err := os.WriteFile(p, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

type rig struct {
	h     *hub.Hub
	c     *clock
	gh    *fakeGH
	r     *Reconciler
	s     *sink
	log   *bytes.Buffer
	ghBin string
}

var environ = []string{"PATH=/usr/bin", "HOME=/home/t", "GH_RUN_TAP_SECRET=" + testkit.Secret, "UNRELATED=1", "GH_TOKEN=t0"}

func newRig(t *testing.T) *rig {
	t.Helper()
	c := &clock{t: testkit.Now}
	h := hub.New(c.now)
	gh := &fakeGH{t: t, clock: c}
	buf := &bytes.Buffer{}
	g := &rig{h: h, c: c, gh: gh, s: &sink{}, log: buf, ghBin: fakeGHPath(t, "")}
	g.r = New(Config{
		Hub: h, GH: g.ghBin, Runner: gh, Environ: environ, Now: c.now,
		Log: slog.New(slog.NewTextHandler(io.MultiWriter(buf, testkit.Capture), &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	return g
}

func (g *rig) sub(t *testing.T, r hub.SubRequest) {
	t.Helper()
	if r.Repo == "" {
		r.Repo = testkit.Repo
	}
	if _, _, err := g.h.Subscribe(g.s, r); err != nil {
		t.Fatal(err)
	}
}

func (g *rig) cycle() { g.r.Cycle(context.Background()) }

func (g *rig) status(t *testing.T) *hub.ReconcileStatus {
	t.Helper()
	st := g.h.Status().Reconcile
	if st == nil {
		t.Fatal("no reconcile object in status")
	}
	return st
}

func (g *rig) state(t *testing.T) string { return g.status(t).State }

// webhook ingests a webhook fixture as the receiver would.
func (g *rig) webhook(t *testing.T, name string) {
	t.Helper()
	e, err := event.Normalize(testkit.Fixture(t, name), "guid-"+strings.TrimSuffix(name, ".payload.json"))
	if err != nil {
		t.Fatal(err)
	}
	g.h.RecordDelivery()
	if v, _ := g.h.Ingest(e); v != hub.Delivered {
		t.Fatalf("webhook %s: %v", name, v)
	}
}

// B27: with no subscription the reconciler spawns nothing.
func TestNoSubscriptionsNoCalls(t *testing.T) {
	g := newRig(t)
	tick := make(chan time.Time)
	done := make(chan struct{}, 1)
	g.r = New(Config{Hub: g.h, GH: g.ghBin, Runner: g.gh, Now: g.c.now, Tick: tick,
		AfterCycle: func() { done <- struct{}{} }, Log: testkit.Logger()})
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() { g.r.Run(ctx); close(stopped) }()
	for range 10 {
		g.c.add(Interval)
		tick <- g.c.now()
		<-done
	}
	cancel()
	<-stopped
	if n := g.gh.n(); n != 0 {
		t.Fatalf("%d gh calls with no subscription", n)
	}
	if st := g.state(t); st != StateIdle {
		t.Errorf("state %q, want idle", st)
	}
}

// B28: the exact argv per selector kind and for a tracked run, the
// child's environment, and one call at a time.
func TestArgvPerKind(t *testing.T) {
	g := newRig(t)
	const prefix = "3484a3f"
	g.gh.answer = func(_ context.Context, c sysexec.Cmd) (sysexec.Result, error) {
		time.Sleep(time.Millisecond) // widen the window for an overlap
		switch p := pathOf(c); {
		case strings.Contains(p, "/commits/"), strings.Contains(p, "/pulls/"):
			return reply200(`{"sha":"`+testkit.SHA+`"}`, nil), nil
		case strings.Contains(p, "/actions/runs/"):
			return reply200(runJSON(t, "requested", g.c.now(), nil), nil), nil
		default:
			return reply200(`[]`, nil), nil
		}
	}
	g.sub(t, hub.SubRequest{SHA: testkit.SHA})
	g.sub(t, hub.SubRequest{SHA: prefix})
	g.sub(t, hub.SubRequest{PR: testkit.PR})
	g.sub(t, hub.SubRequest{Workflow: "test"})
	g.sub(t, hub.SubRequest{Workflow: "build"})
	g.webhook(t, "requested.payload.json") // a tracked run
	g.cycle()

	base := []string{"api", "--hostname", "github.com", "--method", "GET", "--include", "--jq"}
	argv := func(jq, path string) []string { return append(append(append([]string{}, base...), jq), path) }
	r := "repos/" + testkit.Repo
	headSHA := r + "/actions/runs?head_sha=" + testkit.SHA + "&per_page=30"
	want := [][]string{
		argv(runProjection, fmt.Sprintf("%s/actions/runs/%d", r, testkit.RunID)),
		argv(pullProjection, r+"/pulls/2"),
		argv(listProjection, headSHA),
		argv(commitProjection, r+"/commits/"+prefix),
		argv(listProjection, headSHA),
		argv(listProjection, headSHA),
		argv(listProjection, r+"/actions/runs?per_page=30"),
	}
	g.gh.mu.Lock()
	calls := g.gh.calls
	g.gh.mu.Unlock()
	if len(calls) != len(want) {
		t.Fatalf("%d calls, want %d: %q", len(calls), len(want), g.gh.paths())
	}
	wantEnv := ghapi.Env(environ)
	for i, c := range calls {
		if !reflect.DeepEqual(c.Args, want[i]) {
			t.Errorf("call %d argv\n got %q\nwant %q", i, c.Args, want[i])
		}
		if c.Path != g.ghBin || c.Stdin != nil || c.MaxStdout != MaxStdout {
			t.Errorf("call %d cmd %+v", i, c)
		}
		if !reflect.DeepEqual(c.Env, wantEnv) {
			t.Errorf("call %d env %q, want %q", i, c.Env, wantEnv)
		}
		for _, kv := range c.Env {
			if strings.HasPrefix(kv, "UNRELATED=") || strings.Contains(kv, testkit.Secret) {
				t.Errorf("call %d env carries %q", i, kv)
			}
		}
	}
	if g.gh.overlap {
		t.Error("two gh calls ran at once")
	}
	if st := g.state(t); st != StateOK {
		t.Errorf("state %q", st)
	}

	// The next cycle reuses the resolved prefix and sends the pull
	// request conditionally only once its head SHA is known.
	g.c.add(Interval)
	g.cycle()
	for _, p := range g.gh.paths()[len(want):] {
		if strings.Contains(p, "/commits/") {
			t.Errorf("prefix resolved again: %s", p)
		}
	}
}

// B29: a second poll sends If-None-Match; a 304 (exit 1) is a success; a
// malformed ETag is not kept; an ETag is kept only for a fully applied
// response.
func TestETags(t *testing.T) {
	t.Run("304", func(t *testing.T) {
		g := newRig(t)
		g.gh.answer = func(_ context.Context, c sysexec.Cmd) (sysexec.Result, error) {
			if g.gh.n() == 1 {
				return reply200(`[]`, map[string]string{"ETag": `W/"abc"`}), nil
			}
			return response(304, map[string]string{"X-Ratelimit-Remaining": "4999"}, ""), nil
		}
		g.sub(t, hub.SubRequest{SHA: testkit.SHA})
		g.cycle()
		g.c.add(Interval)
		g.cycle()
		if got := g.gh.ifNoneMatch(0); got != "" {
			t.Errorf("first call sent If-None-Match %q", got)
		}
		if got := g.gh.ifNoneMatch(1); got != `W/"abc"` {
			t.Errorf("second call If-None-Match %q", got)
		}
		st := g.status(t)
		if st.State != StateOK || st.NotModified != 1 || st.Calls != 2 || st.LastError != nil {
			t.Errorf("status %+v", st)
		}
	})

	t.Run("tracked run body that is not a run", func(t *testing.T) {
		g := newRig(t)
		g.gh.answer = func(_ context.Context, c sysexec.Cmd) (sysexec.Result, error) {
			if strings.Contains(pathOf(c), "/actions/runs/") {
				return reply200(`[]`, map[string]string{"ETag": `W/"bad"`}), nil
			}
			return reply200(`[]`, nil), nil
		}
		g.sub(t, hub.SubRequest{SHA: testkit.SHA})
		g.webhook(t, "requested.payload.json")
		g.cycle()
		st := g.status(t)
		if st.LastError == nil || *st.LastError != "bad output" {
			t.Fatalf("last_error %v, want bad output", st.LastError)
		}
		g.c.add(Interval)
		g.cycle()
		var runCalls []int
		for i, p := range g.gh.paths() {
			if strings.Contains(p, "/actions/runs/") {
				runCalls = append(runCalls, i)
			}
		}
		if len(runCalls) != 2 {
			t.Fatalf("tracked run polled %d times, want 2", len(runCalls))
		}
		if got := g.gh.ifNoneMatch(runCalls[1]); got != "" {
			t.Errorf("ETag of a body that was not a run was kept: If-None-Match %q", got)
		}
	})

	t.Run("body that is not a run under the quota floor stops the cycle", func(t *testing.T) {
		g := newRig(t)
		low := map[string]string{"X-Ratelimit-Remaining": "10", "X-Ratelimit-Reset": strconv.FormatInt(testkit.Now.Add(time.Hour).Unix(), 10)}
		g.gh.answer = func(_ context.Context, c sysexec.Cmd) (sysexec.Result, error) {
			if strings.Contains(pathOf(c), "/actions/runs/") {
				return reply200(`[]`, low), nil
			}
			return reply200(`[]`, nil), nil
		}
		g.sub(t, hub.SubRequest{SHA: testkit.SHA})
		g.webhook(t, "requested.payload.json")
		g.cycle()
		if n := g.gh.n(); n != 1 || g.state(t) != StateRateLimited {
			t.Errorf("%d calls, state %q; want 1 call, rate_limited", n, g.state(t))
		}
	})

	t.Run("malformed", func(t *testing.T) {
		for _, tag := range []string{`abc`, `"a b"`, `"` + strings.Repeat("a", 129) + `"`, "\"a\"\x00"} {
			g := newRig(t)
			g.gh.answer = func(context.Context, sysexec.Cmd) (sysexec.Result, error) {
				return reply200(`[]`, map[string]string{"ETag": tag}), nil
			}
			g.sub(t, hub.SubRequest{SHA: testkit.SHA})
			g.cycle()
			g.c.add(Interval)
			g.cycle()
			if got := g.gh.ifNoneMatch(1); got != "" {
				t.Errorf("ETag %q was stored and sent as %q", tag, got)
			}
		}
	})

	// Twelve new runs for one selector: the hub takes ten, so the page
	// must be fetched again rather than answered with a 304.
	t.Run("partly applied", func(t *testing.T) {
		g := newRig(t)
		var runs []string
		for i := range 12 {
			runs = append(runs, runJSON(t, "in_progress", g.c.now().Add(-time.Duration(i)*time.Minute),
				func(r map[string]any) { r["id"] = 1000 + i }))
		}
		g.gh.answer = func(_ context.Context, c sysexec.Cmd) (sysexec.Result, error) {
			if strings.Contains(pathOf(c), "/actions/runs/") {
				return response(304, nil, ""), nil // the runs it took, now tracked
			}
			return reply200("["+strings.Join(runs, ",")+"]", map[string]string{"ETag": `"v1"`}), nil
		}
		g.sub(t, hub.SubRequest{SHA: testkit.SHA})
		var sel []int // indexes of the selector's calls
		for range 3 {
			from := g.gh.n()
			g.cycle()
			g.c.add(Interval)
			for i, p := range g.gh.paths()[from:] {
				if strings.Contains(p, "head_sha=") {
					sel = append(sel, from+i)
				}
			}
		}
		if len(sel) != 3 {
			t.Fatalf("selector polled %d times in three cycles", len(sel))
		}
		if got := g.gh.ifNoneMatch(sel[1]); got != "" {
			t.Errorf("partly applied page stored its ETag: %q", got)
		}
		if got := g.gh.ifNoneMatch(sel[2]); got != `"v1"` {
			t.Errorf("fully applied page did not store its ETag: %q", got)
		}
	})

	t.Run("lru", func(t *testing.T) {
		c := newETagCache(ETagMax)
		for i := range ETagMax + 100 {
			c.put("p"+strconv.Itoa(i), "", `"t"`)
			if i == 10 {
				c.get("p0", "") // p0 is now recent
			}
		}
		if c.len() != ETagMax {
			t.Fatalf("cache holds %d, want %d", c.len(), ETagMax)
		}
		if _, ok := c.get("p1", ""); ok {
			t.Error("least recently used entry survived")
		}
		if _, ok := c.get("p"+strconv.Itoa(ETagMax+99), ""); !ok {
			t.Error("newest entry evicted")
		}
		if _, ok := c.get("p5", "other"); ok {
			t.Error("entry found under another selector set")
		}
	})
}

// B32: 50 targets with a budget of 20 calls take three cycles, and a
// cycle ends at 45 s however many calls are left.
func TestBudgetAndDeadline(t *testing.T) {
	g := newRig(t)
	for i := range 50 {
		// One sink per subscription: a connection holds at most 32.
		if _, _, err := g.h.Subscribe(&sink{}, hub.SubRequest{Repo: testkit.Repo, SHA: fmt.Sprintf("%040x", i+1)}); err != nil {
			t.Fatal(err)
		}
	}
	seen := map[string]bool{}
	for cycle := 1; cycle <= 3; cycle++ {
		before := g.gh.n()
		g.cycle()
		n := g.gh.n() - before
		if n != CallsPerCycle {
			t.Errorf("cycle %d made %d calls, want %d", cycle, n, CallsPerCycle)
		}
		// The least recently polled go first, so no target repeats until
		// all 50 have had a call.
		fresh := min(CallsPerCycle, 50-(cycle-1)*CallsPerCycle)
		for _, p := range g.gh.paths()[before : before+fresh] {
			if seen[p] {
				t.Errorf("cycle %d polled %s twice before the rest", cycle, p)
			}
			seen[p] = true
		}
		g.c.add(Interval)
	}
	if len(seen) != 50 {
		t.Errorf("%d of 50 targets polled in three cycles", len(seen))
	}

	g.gh.step = 5 * time.Second
	before := g.gh.n()
	g.cycle()
	if n := g.gh.n() - before; n != 9 {
		t.Errorf("a cycle of 5 s calls made %d calls, want 9 (45 s)", n)
	}
}

// A pr selector that the budget cuts off after pulls/{n} has not been
// polled: its head_sha query still gets a turn at least every other cycle.
func TestBudgetCutsPRSelector(t *testing.T) {
	g := newRig(t)
	g.sub(t, hub.SubRequest{PR: testkit.PR})
	var runs []string
	byPath := map[string]string{}
	for i := range 19 {
		raw := runJSON(t, "in_progress", g.c.now().Add(-time.Duration(i)*time.Minute),
			func(r map[string]any) { r["id"] = 1000 + i })
		runs = append(runs, raw)
		byPath[fmt.Sprintf("repos/%s/actions/runs/%d", testkit.Repo, 1000+i)] = raw
	}
	g.gh.answer = func(_ context.Context, c sysexec.Cmd) (sysexec.Result, error) {
		p := pathOf(c)
		switch {
		case strings.Contains(p, "/pulls/"):
			return reply200(`{"sha":"`+testkit.SHA+`"}`, nil), nil
		case strings.Contains(p, "head_sha="):
			return reply200("["+strings.Join(runs, ",")+"]", nil), nil
		case byPath[p] != "":
			return reply200(byPath[p], nil), nil
		}
		return reply200(`[]`, nil), nil
	}
	missed := 0
	for cycle := 1; cycle <= 10; cycle++ {
		before := g.gh.n()
		g.cycle()
		queried := false
		for _, p := range g.gh.paths()[before:] {
			if strings.Contains(p, "head_sha=") {
				queried = true
			}
		}
		if queried {
			missed = 0
		} else if missed++; missed > 1 {
			t.Errorf("cycle %d: head_sha not queried for %d cycles", cycle, missed)
		}
		g.c.add(Interval)
	}
	if n := len(g.h.PollSet().Runs); n != 19 {
		t.Errorf("%d tracked runs, want 19", n)
	}
}

// B32: with more tracked runs than one cycle's budget, the selectors
// still get their turn, and every run is reached (section 4.3: what a
// cycle leaves over goes first in the next).
func TestBudgetRunsAndSelectors(t *testing.T) {
	g := newRig(t)
	other := strings.Repeat("b", 40)
	g.sub(t, hub.SubRequest{SHA: testkit.SHA})
	g.sub(t, hub.SubRequest{SHA: other})
	var runs []string
	for i := range 25 {
		runs = append(runs, runJSON(t, "in_progress", g.c.now().Add(-time.Duration(i)*time.Minute),
			func(r map[string]any) { r["id"] = 1000 + i }))
	}
	byPath := map[string]string{}
	for i, raw := range runs {
		byPath[fmt.Sprintf("repos/%s/actions/runs/%d", testkit.Repo, 1000+i)] = raw
	}
	g.gh.answer = func(_ context.Context, c sysexec.Cmd) (sysexec.Result, error) {
		p := pathOf(c)
		switch {
		case strings.Contains(p, "head_sha="+testkit.SHA):
			return reply200("["+strings.Join(runs, ",")+"]", nil), nil
		case byPath[p] != "":
			return reply200(byPath[p], nil), nil
		}
		return reply200(`[]`, nil), nil
	}
	sel := map[string]string{
		testkit.SHA: "head_sha=" + testkit.SHA,
		other:       "head_sha=" + other,
	}
	polled := map[string]bool{}
	lastSeen := map[string]int{}
	for cycle := 1; cycle <= 10; cycle++ {
		before := g.gh.n()
		g.cycle()
		for _, p := range g.gh.paths()[before:] {
			polled[p] = true
			for k, q := range sel {
				if strings.Contains(p, q) {
					lastSeen[k] = cycle
				}
			}
		}
		for k := range sel {
			if cycle-lastSeen[k] >= 2 {
				t.Errorf("cycle %d: selector %s last polled in cycle %d", cycle, k[:7], lastSeen[k])
			}
		}
		g.c.add(Interval)
	}
	for p := range byPath {
		if !polled[p] {
			t.Errorf("%s never polled in 10 cycles", p)
		}
	}
}

// B33: section 4.5 row by row.
func TestResponseTable(t *testing.T) {
	type check func(t *testing.T, g *rig)
	paused := func(d time.Duration) check {
		return func(t *testing.T, g *rig) {
			st := g.status(t)
			want := g.c.now().Add(d)
			if st.PausedUntil == nil || !st.PausedUntil.Equal(want) {
				t.Errorf("paused_until %v, want %v", st.PausedUntil, want)
			}
		}
	}
	reset := testkit.Now.Add(2 * time.Minute).Unix()
	far := testkit.Now.Add(3 * time.Hour).Unix()
	past := testkit.Now.Add(-time.Hour).Unix()
	rows := []struct {
		name   string
		res    sysexec.Result
		state  string
		checks []check
	}{
		{"200", reply200(`[]`, nil), StateOK, nil},
		{"304", response(304, nil, ""), StateOK, nil},
		{"401", response(401, nil, `{"message":"Bad credentials"}`), StateAuth, []check{paused(AuthRecheck)}},
		{"403 retry-after short", response(403, map[string]string{"Retry-After": "10"}, ""), StateRateLimited, []check{paused(time.Minute)}},
		{"429 retry-after long", response(429, map[string]string{"Retry-After": "7200"}, ""), StateRateLimited, []check{paused(time.Hour)}},
		{"403 remaining 0", response(403, map[string]string{"X-Ratelimit-Remaining": "0", "X-Ratelimit-Reset": strconv.FormatInt(reset, 10)}, ""),
			StateRateLimited, []check{paused(2*time.Minute + ResetMargin)}},
		{"429 remaining 0 far reset", response(429, map[string]string{"X-Ratelimit-Remaining": "0", "X-Ratelimit-Reset": strconv.FormatInt(far, 10)}, ""),
			StateRateLimited, []check{paused(time.Hour)}},
		{"403 remaining 0 past reset", response(403, map[string]string{"X-Ratelimit-Remaining": "0", "X-Ratelimit-Reset": strconv.FormatInt(past, 10)}, ""),
			StateRateLimited, []check{paused(time.Minute)}},
		{"403 neither", response(403, nil, ""), StateRateLimited, []check{paused(time.Minute)}},
		{"200 under the floor", reply200(`[]`, map[string]string{"X-Ratelimit-Remaining": "499", "X-Ratelimit-Reset": strconv.FormatInt(reset, 10)}),
			StateRateLimited, []check{paused(2 * time.Minute)}},
		{"304 under the floor", response(304, map[string]string{"X-Ratelimit-Remaining": "12", "X-Ratelimit-Reset": strconv.FormatInt(reset, 10)}, ""),
			StateRateLimited, []check{paused(2 * time.Minute)}},
		{"200 at the floor", reply200(`[]`, map[string]string{"X-Ratelimit-Remaining": "500", "X-Ratelimit-Reset": strconv.FormatInt(reset, 10)}), StateOK, nil},
		{"404 selector", response(404, nil, `{"message":"Not Found"}`), StateOK, nil},
		{"500", response(500, nil, ""), StateBackoff, nil},
		{"502", response(502, nil, ""), StateBackoff, nil},
		{"exit with no status", sysexec.Result{ExitCode: 1, Stderr: []byte("error connecting to api.github.com\n")}, StateBackoff, nil},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			g := newRig(t)
			g.gh.answer = func(context.Context, sysexec.Cmd) (sysexec.Result, error) { return row.res, nil }
			g.sub(t, hub.SubRequest{SHA: testkit.SHA})
			g.cycle()
			if st := g.state(t); st != row.state {
				t.Errorf("state %q, want %q", st, row.state)
			}
			for _, c := range row.checks {
				c(t, g)
			}
		})
	}
}

func TestPauses(t *testing.T) {
	t.Run("nothing runs while paused, and a success clears the streak", func(t *testing.T) {
		g := newRig(t)
		var next sysexec.Result
		g.gh.answer = func(_ context.Context, c sysexec.Cmd) (sysexec.Result, error) {
			if next.ExitCode == 0 && strings.Contains(pathOf(c), "/pulls/") {
				return reply200(`{"sha":"`+testkit.SHA+`"}`, nil), nil
			}
			return next, nil
		}
		g.sub(t, hub.SubRequest{SHA: testkit.SHA})
		g.sub(t, hub.SubRequest{PR: testkit.PR})
		next = response(403, nil, "")
		g.cycle()
		if n := g.gh.n(); n != 1 {
			t.Fatalf("a rate-limited cycle made %d calls, want 1", n)
		}
		g.c.add(59 * time.Second)
		g.cycle()
		if n := g.gh.n(); n != 1 || g.state(t) != StateRateLimited {
			t.Fatalf("paused cycle made %d calls, state %q", n, g.state(t))
		}
		g.c.add(time.Second)
		g.cycle() // a second 403 with neither header doubles
		if g.status(t).PausedUntil.Sub(g.c.now()) != 2*time.Minute {
			t.Errorf("second pause %v, want 2m", g.status(t).PausedUntil.Sub(g.c.now()))
		}
		g.c.add(2 * time.Minute)
		next = reply200(`[]`, nil)
		g.cycle()
		if g.state(t) != StateOK {
			t.Fatalf("state %q after a success", g.state(t))
		}
		g.c.add(Interval)
		next = response(403, nil, "")
		g.cycle()
		if d := g.status(t).PausedUntil.Sub(g.c.now()); d != time.Minute {
			t.Errorf("pause after a success %v, want the 60 s base", d)
		}
	})

	t.Run("auth rechecks every 15 minutes with one call", func(t *testing.T) {
		g := newRig(t)
		next := response(401, nil, "")
		g.gh.answer = func(context.Context, sysexec.Cmd) (sysexec.Result, error) { return next, nil }
		for i := range 5 {
			g.sub(t, hub.SubRequest{SHA: fmt.Sprintf("%040x", i+1)})
		}
		g.cycle()
		for range 14 {
			g.c.add(Interval)
			g.cycle()
		}
		if n := g.gh.n(); n != 1 {
			t.Fatalf("%d calls within 15 minutes of a 401", n)
		}
		g.c.add(Interval)
		g.cycle()
		if n := g.gh.n(); n != 2 {
			t.Fatalf("recheck made %d calls in all, want 2", n)
		}
		next = reply200(`[]`, nil)
		g.c.add(AuthRecheck)
		g.cycle()
		if n := g.gh.n(); n != 3 || g.state(t) != StateOK {
			t.Fatalf("recheck after auth came back: %d calls, state %q", n, g.state(t))
		}
		g.c.add(Interval)
		g.cycle()
		if n := g.gh.n(); n != 8 {
			t.Errorf("after recovery %d calls in all, want 8", n)
		}
	})

	t.Run("a recheck that fails in auth waits another 15 minutes", func(t *testing.T) {
		g := newRig(t)
		next := response(401, nil, "")
		g.gh.answer = func(context.Context, sysexec.Cmd) (sysexec.Result, error) { return next, nil }
		g.sub(t, hub.SubRequest{SHA: testkit.SHA})
		g.cycle()
		g.c.add(AuthRecheck)
		next = response(500, nil, "")
		g.cycle()
		if n := g.gh.n(); n != 2 || g.state(t) != StateAuth {
			t.Fatalf("recheck: %d calls, state %q; want 2 calls, auth", n, g.state(t))
		}
		for range 14 {
			g.c.add(Interval)
			g.cycle()
		}
		if n := g.gh.n(); n != 2 {
			t.Fatalf("%d calls within 15 minutes of a failed recheck, want 2", n)
		}
		g.c.add(Interval)
		g.cycle()
		if n := g.gh.n(); n != 3 {
			t.Errorf("%d calls after 15 minutes, want 3", n)
		}
	})

	// A reset already past is no reset: the pause doubles like one with
	// neither header, under the quota floor and on a 403 alike.
	pastReset := map[string]string{"X-Ratelimit-Reset": strconv.FormatInt(testkit.Now.Add(-time.Hour).Unix(), 10)}
	for name, res := range map[string]func() sysexec.Result{
		"403 with a reset already past doubles": func() sysexec.Result {
			return response(403, map[string]string{"X-Ratelimit-Remaining": "0", "X-Ratelimit-Reset": pastReset["X-Ratelimit-Reset"]}, "")
		},
		"under the floor with a reset already past doubles": func() sysexec.Result {
			return reply200(`[]`, map[string]string{"X-Ratelimit-Remaining": "10", "X-Ratelimit-Reset": pastReset["X-Ratelimit-Reset"]})
		},
	} {
		t.Run(name, func(t *testing.T) {
			g := newRig(t)
			g.gh.answer = func(context.Context, sysexec.Cmd) (sysexec.Result, error) { return res(), nil }
			g.sub(t, hub.SubRequest{SHA: testkit.SHA})
			for i, want := range []time.Duration{time.Minute, 2 * time.Minute, 4 * time.Minute} {
				before := g.gh.n()
				g.cycle()
				if n := g.gh.n() - before; n != 1 {
					t.Fatalf("pause %d: cycle made %d calls, want 1", i+1, n)
				}
				st := g.status(t)
				if st.PausedUntil == nil || st.PausedUntil.Sub(g.c.now()) != want {
					t.Fatalf("pause %d: paused_until %v, want now + %v", i+1, st.PausedUntil, want)
				}
				g.c.add(want)
			}
		})
	}

	t.Run("target backoff doubles and resets", func(t *testing.T) {
		g := newRig(t)
		next := response(500, nil, "")
		g.gh.answer = func(context.Context, sysexec.Cmd) (sysexec.Result, error) { return next, nil }
		g.sub(t, hub.SubRequest{SHA: testkit.SHA})
		calls := func(steps ...time.Duration) {
			for _, d := range steps {
				g.c.add(d)
				g.cycle()
			}
		}
		g.cycle()                             // fails: 60 s
		calls(30*time.Second, 30*time.Second) // second call at +60 s fails: 120 s
		if n := g.gh.n(); n != 2 {
			t.Fatalf("%d calls, want 2", n)
		}
		calls(60*time.Second, 60*time.Second) // third at +120 s
		if n := g.gh.n(); n != 3 {
			t.Fatalf("%d calls, want 3", n)
		}
		if g.state(t) != StateBackoff {
			t.Errorf("state %q", g.state(t))
		}
		next = reply200(`[]`, nil)
		calls(4 * time.Minute)
		next = response(500, nil, "")
		calls(Interval, Interval) // fails, then waits only the 60 s base
		if n := g.gh.n(); n != 6 {
			t.Errorf("%d calls, want 6: backoff did not reset after a success", n)
		}
	})

	t.Run("404 on a tracked run three times stops polling it", func(t *testing.T) {
		g := newRig(t)
		g.gh.answer = func(_ context.Context, c sysexec.Cmd) (sysexec.Result, error) {
			if strings.Contains(pathOf(c), "/actions/runs/") {
				return response(404, nil, ""), nil
			}
			return reply200(`[]`, nil), nil
		}
		g.sub(t, hub.SubRequest{SHA: testkit.SHA})
		g.webhook(t, "requested.payload.json")
		runCalls := func() (n int) {
			for _, p := range g.gh.paths() {
				if strings.Contains(p, "/actions/runs/") {
					n++
				}
			}
			return
		}
		for range 5 {
			g.cycle()
			g.c.add(Interval)
		}
		if n := runCalls(); n != NotFoundLimit {
			t.Errorf("tracked run polled %d times, want %d", n, NotFoundLimit)
		}
		if g.state(t) != StateOK {
			t.Errorf("state %q; a 404 is not a reconciler failure", g.state(t))
		}
	})

	t.Run("404 on a selector waits 15 minutes", func(t *testing.T) {
		g := newRig(t)
		g.gh.answer = func(context.Context, sysexec.Cmd) (sysexec.Result, error) { return response(404, nil, ""), nil }
		g.sub(t, hub.SubRequest{PR: 99})
		g.cycle()
		for range 14 {
			g.c.add(Interval)
			g.cycle()
		}
		if n := g.gh.n(); n != 1 {
			t.Fatalf("%d calls within 15 minutes", n)
		}
		g.c.add(Interval)
		g.cycle()
		if n := g.gh.n(); n != 2 {
			t.Errorf("%d calls after 15 minutes, want 2", n)
		}
	})
}

// Log lines carry the exit, status, quota and the first stderr line,
// never a raw header or later stderr.
func TestCallLog(t *testing.T) {
	g := newRig(t)
	g.gh.answer = func(context.Context, sysexec.Cmd) (sysexec.Result, error) {
		res := response(502, map[string]string{"X-Ratelimit-Remaining": "4321", "X-Ratelimit-Reset": "1700000000", "X-Github-Request-Id": "REQ-ID-1"}, "")
		res.Stderr = []byte("gh: Bad Gateway (HTTP 502)\n" + testkit.Secret + "\n")
		return res, nil
	}
	g.sub(t, hub.SubRequest{SHA: testkit.SHA})
	g.cycle()
	out := g.log.String()
	for _, want := range []string{"exit=1", "http=502", "remaining=4321", "reset=1700000000", `stderr="gh: Bad Gateway (HTTP 502)"`, "error=\"http 502\"", "retry_in=1m0s", "reconcile state changed", "to=backoff"} {
		if !strings.Contains(out, want) {
			t.Errorf("log lacks %s:\n%s", want, out)
		}
	}
	for _, bad := range []string{"REQ-ID-1", testkit.Secret} {
		if strings.Contains(out, bad) {
			t.Errorf("log carries %q", bad)
		}
	}
	if st := g.status(t); st.LastError == nil || *st.LastError != "http 502" {
		t.Errorf("last_error %v", st.LastError)
	}
}

// B34: a hung gh is killed at the call timeout plus the grace, three
// timeouts in a row set state timeout, and shutdown cancels a call in
// flight and discards its result.
func TestTimeouts(t *testing.T) {
	t.Run("deadline and state", func(t *testing.T) {
		g := newRig(t)
		var deadlines []time.Duration
		g.gh.answer = func(ctx context.Context, _ sysexec.Cmd) (sysexec.Result, error) {
			dl, ok := ctx.Deadline()
			if !ok {
				t.Error("call has no deadline")
			}
			deadlines = append(deadlines, time.Until(dl))
			return sysexec.Result{}, context.DeadlineExceeded
		}
		for i := range 3 {
			g.sub(t, hub.SubRequest{SHA: fmt.Sprintf("%040x", i+1)})
		}
		g.cycle()
		for _, d := range deadlines {
			if d > CallTimeout || d < CallTimeout-time.Second {
				t.Errorf("call deadline %v away, want %v", d, CallTimeout)
			}
		}
		st := g.status(t)
		if st.State != StateTimeout || st.LastError == nil || *st.LastError != "timeout" {
			t.Errorf("status %+v", st)
		}
	})

	t.Run("two timeouts are a backoff", func(t *testing.T) {
		g := newRig(t)
		g.gh.answer = func(_ context.Context, c sysexec.Cmd) (sysexec.Result, error) {
			return sysexec.Result{}, context.DeadlineExceeded
		}
		for i := range 2 {
			g.sub(t, hub.SubRequest{SHA: fmt.Sprintf("%040x", i+1)})
		}
		g.cycle()
		if st := g.state(t); st != StateBackoff {
			t.Errorf("state %q", st)
		}
	})

	t.Run("hung gh is killed after the grace", func(t *testing.T) {
		if testing.Short() {
			t.Skip("waits for the SIGKILL grace")
		}
		c := &clock{t: testkit.Now}
		h := hub.New(c.now)
		if _, _, err := h.Subscribe(&sink{}, hub.SubRequest{Repo: testkit.Repo, SHA: testkit.SHA}); err != nil {
			t.Fatal(err)
		}
		// Ignore SIGTERM; the ignore is inherited by sleep.
		bin := fakeGHPath(t, "#!/bin/sh\ntrap '' TERM\n/bin/sleep 30\n")
		const limit = 300 * time.Millisecond
		r := New(Config{Hub: h, GH: bin, Runner: sysexec.Exec{}, Environ: environ, Now: c.now, CallTimeout: limit, Log: testkit.Logger()})
		start := time.Now()
		r.Cycle(context.Background())
		d := time.Since(start)
		if d < limit+sysexec.WaitDelay-200*time.Millisecond || d > limit+sysexec.WaitDelay+3*time.Second {
			t.Errorf("cycle took %v, want about %v", d, limit+sysexec.WaitDelay)
		}
		if st := h.Status().Reconcile; st.LastError == nil || *st.LastError != "timeout" {
			t.Errorf("status %+v", st)
		}
	})

	t.Run("shutdown discards a call in flight", func(t *testing.T) {
		g := newRig(t)
		g.webhook(t, "requested.payload.json")
		g.sub(t, hub.SubRequest{SHA: testkit.SHA})
		before := len(g.s.events())
		entered := make(chan struct{})
		g.gh.answer = func(ctx context.Context, _ sysexec.Cmd) (sysexec.Result, error) {
			close(entered)
			<-ctx.Done()
			// A runner that ignores the cancel and returns a result: the
			// reconciler must still drop it.
			return reply200(runJSON(t, "completed", g.c.now(), nil), nil), nil
		}
		tick := make(chan time.Time, 1)
		r := New(Config{Hub: g.h, GH: g.ghBin, Runner: g.gh, Environ: environ, Now: g.c.now, Tick: tick, Log: testkit.Logger()})
		ctx, cancel := context.WithCancel(context.Background())
		stopped := make(chan struct{})
		go func() { r.Run(ctx); close(stopped) }()
		tick <- g.c.now()
		<-entered
		start := time.Now()
		cancel()
		r.Stop()
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Fatal("Run did not return after cancel")
		}
		if d := time.Since(start); d > time.Second {
			t.Errorf("Run took %v to return", d)
		}
		if n := len(g.s.events()); n != before {
			t.Errorf("%d events delivered after shutdown", n-before)
		}
		if st := g.h.Status().Reconcile; st.Recovered != 0 || st.Calls != 0 {
			t.Errorf("status after shutdown %+v", st)
		}
	})
}

// A completed transition whose webhook never came reaches the subscriber
// through a tracked-run poll, and counts as recovered.
func TestRecoversMissedCompleted(t *testing.T) {
	g := newRig(t)
	g.sub(t, hub.SubRequest{SHA: testkit.SHA})
	g.webhook(t, "requested.payload.json")
	g.gh.answer = func(_ context.Context, c sysexec.Cmd) (sysexec.Result, error) {
		if strings.Contains(pathOf(c), "/actions/runs/") {
			return reply200(runJSON(t, "completed", g.c.now().Add(-time.Minute), nil), nil), nil
		}
		return reply200(`[]`, nil), nil
	}
	g.cycle()
	evs := g.s.events()
	if len(evs) != 2 || evs[1].Status != "completed" || !strings.HasPrefix(evs[1].Delivery, event.PollPrefix) {
		t.Fatalf("events %+v", evs)
	}
	st := g.status(t)
	if st.Recovered != 1 || st.RecoveredSinceDelivery != 1 {
		t.Errorf("status %+v", st)
	}
	if !strings.Contains(g.log.String(), "reconcile found transitions no webhook delivered") {
		t.Error("recovery not logged")
	}
}

// A run GitHub reports for another repository is dropped and counted.
func TestRepoMismatchCounted(t *testing.T) {
	g := newRig(t)
	g.sub(t, hub.SubRequest{SHA: testkit.SHA})
	g.gh.answer = func(context.Context, sysexec.Cmd) (sysexec.Result, error) {
		other := runJSON(t, "completed", g.c.now(), func(r map[string]any) {
			r["repository"] = map[string]any{"full_name": "someone/else"}
		})
		return reply200("["+other+"]", nil), nil
	}
	g.cycle()
	if n := len(g.s.events()); n != 0 {
		t.Errorf("%d events from another repository", n)
	}
	if n := g.h.Status().Rejections[hub.CountInvalid]; n != 1 {
		t.Errorf("invalid_payload %d, want 1", n)
	}
}

func TestNoGH(t *testing.T) {
	g := newRig(t)
	g.sub(t, hub.SubRequest{SHA: testkit.SHA})
	for _, bin := range []string{filepath.Join(t.TempDir(), "missing"), t.TempDir()} {
		r := New(Config{Hub: g.h, GH: bin, Runner: g.gh, Now: g.c.now, Log: testkit.Logger()})
		r.Cycle(context.Background())
		if st := g.state(t); st != StateNoGH {
			t.Errorf("%s: state %q", bin, st)
		}
	}
	noexec := filepath.Join(t.TempDir(), "gh")
	if err := os.WriteFile(noexec, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	r := New(Config{Hub: g.h, GH: noexec, Runner: g.gh, Now: g.c.now, Log: testkit.Logger()})
	r.Cycle(context.Background())
	if st := g.state(t); st != StateNoGH {
		t.Errorf("non-executable: state %q", st)
	}
	if g.gh.n() != 0 {
		t.Errorf("%d calls without gh", g.gh.n())
	}
	// gh comes back, as after an upgrade.
	if err := os.Chmod(noexec, 0o755); err != nil {
		t.Fatal(err)
	}
	r.Cycle(context.Background())
	if st := g.state(t); st != StateOK || g.gh.n() != 1 {
		t.Errorf("after gh returned: state %q, %d calls", st, g.gh.n())
	}
}

// B36: no stuck notice while polls fail. A cycle whose tracked-run poll
// confirms 26 minutes of quiet but whose selector call fails ends in
// backoff and fires nothing; the next cycle that ends ok fires one.
func TestStuckWaitsForOKCycle(t *testing.T) {
	g := newRig(t)
	g.sub(t, hub.SubRequest{SHA: testkit.SHA})
	g.webhook(t, "requested.payload.json")
	quiet := time.Date(2020, 10, 5, 16, 33, 24, 0, time.UTC) // the fixture's updated_at
	failList := true
	g.gh.answer = func(_ context.Context, c sysexec.Cmd) (sysexec.Result, error) {
		if strings.Contains(pathOf(c), "/actions/runs/") {
			return reply200(runJSON(t, "queued", quiet, nil), nil), nil
		}
		if failList {
			return response(500, nil, ""), nil
		}
		return reply200(`[]`, nil), nil
	}
	g.c.add(20 * time.Minute)
	g.cycle()
	if st := g.status(t); st.State != StateBackoff || st.Stuck != 0 {
		t.Fatalf("failing cycle status %+v", st)
	}
	if evs := g.s.events(); len(evs) != 1 {
		t.Fatalf("a failing cycle delivered %d events", len(evs)-1)
	}

	failList = false
	g.c.add(time.Minute)
	g.cycle()
	g.c.add(time.Minute)
	g.cycle()
	if st := g.status(t); st.State != StateOK || st.Stuck != 1 {
		t.Fatalf("ok cycle status %+v", st)
	}
	evs := g.s.events()
	if len(evs) != 2 || evs[1].StuckS == 0 || !strings.Contains(evs[1].Line, " (stuck ") {
		t.Fatalf("events %+v", evs)
	}
	if !strings.Contains(g.log.String(), "runs unchanged past the stuck threshold") {
		t.Error("notice not logged")
	}
}

// B36: a stuck queued run answers its own GET with 304 after the first
// poll, so the confirming poll in production is a 304. It must still fire
// the notice once.
func TestStuckConfirmedBy304(t *testing.T) {
	g := newRig(t)
	g.sub(t, hub.SubRequest{SHA: testkit.SHA})
	g.webhook(t, "requested.payload.json")
	quiet := time.Date(2020, 10, 5, 16, 33, 24, 0, time.UTC) // the fixture's updated_at
	var full, notModified int
	g.gh.answer = func(_ context.Context, c sysexec.Cmd) (sysexec.Result, error) {
		if !strings.Contains(pathOf(c), "/actions/runs/") {
			return reply200(`[]`, nil), nil
		}
		if full == 0 {
			full++
			return reply200(runJSON(t, "queued", quiet, nil), map[string]string{"ETag": `W/"q1"`}), nil
		}
		notModified++
		return response(304, nil, ""), nil
	}
	g.cycle()
	if evs := g.s.events(); len(evs) != 1 {
		t.Fatalf("first poll delivered %d events", len(evs)-1)
	}
	g.c.add(20 * time.Minute)
	g.cycle()
	if full != 1 || notModified == 0 {
		t.Fatalf("run GETs: %d full, %d not modified", full, notModified)
	}
	evs := g.s.events()
	if len(evs) != 2 || evs[1].StuckS == 0 || !strings.Contains(evs[1].Line, " (stuck ") {
		t.Fatalf("events %+v", evs)
	}
	g.c.add(time.Hour)
	g.cycle()
	if n := len(g.s.events()); n != 2 {
		t.Fatalf("notice fired again: %d events", n)
	}
	if st := g.status(t); st.Stuck != 1 {
		t.Fatalf("status %+v", st)
	}
}
