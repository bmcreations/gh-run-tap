package daemon_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/daemon"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
	"github.com/bmcreations/gh-run-tap/internal/tapsock"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

// ghStub answers gh calls by path. It never runs a program.
type ghStub struct {
	mu     sync.Mutex
	answer func(ctx context.Context, path string) (sysexec.Result, error)
	calls  atomic.Int32
}

func (g *ghStub) Run(ctx context.Context, c sysexec.Cmd) (sysexec.Result, error) {
	g.calls.Add(1)
	g.mu.Lock()
	f := g.answer
	g.mu.Unlock()
	return f(ctx, c.Args[len(c.Args)-1])
}

func (g *ghStub) set(f func(ctx context.Context, path string) (sysexec.Result, error)) {
	g.mu.Lock()
	g.answer = f
	g.mu.Unlock()
}

func ghReply(status int, body string) sysexec.Result {
	res := sysexec.Result{Stdout: []byte(fmt.Sprintf("HTTP/2.0 %d X\r\nX-Ratelimit-Remaining: 4999\r\n\r\n%s", status, body))}
	if status != 200 {
		res.ExitCode = 1
	}
	return res
}

// restRun is the fixture run as a poll returns it, with status and
// updated_at a minute before the daemon's clock.
func restRun(t *testing.T, status string) string {
	t.Helper()
	return string(testkit.RESTRun(t, testkit.Fixture(t, "completed.payload.json"), func(r map[string]any) {
		r["status"] = status
		if status != "completed" {
			r["conclusion"] = nil
		}
		r["updated_at"] = testkit.Now.Add(-time.Minute).Format(time.RFC3339)
	}))
}

// trackedRunAnswers answers the tracked run's GET with run and every
// list with an empty page.
func trackedRunAnswers(run func() string) func(context.Context, string) (sysexec.Result, error) {
	return func(_ context.Context, path string) (sysexec.Result, error) {
		if strings.HasSuffix(path, fmt.Sprintf("/actions/runs/%d", testkit.RunID)) {
			return ghReply(200, run()), nil
		}
		return ghReply(200, "[]"), nil
	}
}

func ghBinary(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "gh")
	if err := os.WriteFile(p, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

type pollRig struct {
	d      *daemon.Daemon
	gh     *ghStub
	log    *logBuf
	tick   chan time.Time
	polled chan struct{}
}

func startPolling(t *testing.T, state string, h daemon.Hooks) *pollRig {
	t.Helper()
	r := &pollRig{gh: &ghStub{}, log: &logBuf{}, tick: make(chan time.Time), polled: make(chan struct{}, 1)}
	r.gh.set(func(context.Context, string) (sysexec.Result, error) { return ghReply(200, "[]"), nil })
	h.Runner, h.PollTick = r.gh, r.tick
	h.AfterPoll = func() { r.polled <- struct{}{} }
	if h.Tick == nil {
		h.Tick = never
	}
	d, err := daemon.Start(daemon.WithHooks(daemon.Config{
		Secret:     testkit.Secret,
		SocketPath: filepath.Join(testkit.SocketDir(t), "tap.sock"),
		StatePath:  state,
		GH:         ghBinary(t),
		Environ:    []string{"PATH=/usr/bin", "GH_RUN_TAP_SECRET=" + testkit.Secret},
		Logger:     r.log.logger(),
		Now:        testkit.Clock(testkit.Now),
	}, h))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	r.d = d
	return r
}

// poll runs one reconcile cycle and waits for it.
func (r *pollRig) poll(t *testing.T) {
	t.Helper()
	select {
	case r.tick <- testkit.Now:
	case <-time.After(5 * time.Second):
		t.Fatal("reconciler not listening")
	}
	select {
	case <-r.polled:
	case <-time.After(5 * time.Second):
		t.Fatal("cycle did not finish")
	}
}

func reconcileStatus(t *testing.T, d *daemon.Daemon) hub.ReconcileStatus {
	t.Helper()
	r := d.Hub.Status().Reconcile
	if r == nil {
		t.Fatal("status has no reconcile object")
	}
	return *r
}

// Without --gh the reconciler is off and status says so; with a gh that
// is not there, it is no_gh.
func TestReconcileOffAndNoGH(t *testing.T) {
	d := start(t)
	if st := reconcileStatus(t, d); st.State != "off" {
		t.Errorf("state %q, want off", st.State)
	}
	d2, err := daemon.Start(daemon.Config{
		Secret:     testkit.Secret,
		SocketPath: filepath.Join(testkit.SocketDir(t), "tap.sock"),
		GH:         filepath.Join(t.TempDir(), "gh"),
		Logger:     testkit.Logger(),
		Now:        testkit.Clock(testkit.Now),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	if st := reconcileStatus(t, d2); st.State != "no_gh" {
		t.Errorf("state %q, want no_gh", st.State)
	}
}

// B31, daemon part: a completed transition whose webhook was lost reaches
// a subscriber through the poll, counts as recovered, and the webhook that
// arrives later is not delivered again.
func TestPollRecoversLostCompleted(t *testing.T) {
	r := startPolling(t, "", daemon.Hooks{})
	sub := subscribe(t, r.d, "sha", tapsock.Request{Repo: testkit.Repo, SHA: testkit.SHA})
	postRun(t, r.d, "requested-1", testkit.Fixture(t, "requested.payload.json"))
	if got := sub.lines(t, 1); !strings.HasPrefix(got[0], "test requested") {
		t.Fatalf("lines %q", got)
	}
	r.gh.set(trackedRunAnswers(func() string { return restRun(t, "completed") }))
	r.poll(t)
	if got := sub.lines(t, 1); !strings.HasPrefix(got[0], "test completed/success") {
		t.Fatalf("polled lines %q", got)
	}
	st := reconcileStatus(t, r.d)
	if st.State != "ok" || st.Recovered != 1 || st.RecoveredSinceDelivery != 1 {
		t.Errorf("status %+v", st)
	}

	postRun(t, r.d, "completed-late", testkit.Fixture(t, "completed.payload.json"))
	sub.lines(t, 0)
	if st := reconcileStatus(t, r.d); st.RecoveredSinceDelivery != 0 || st.Recovered != 1 {
		t.Errorf("after the late webhook: %+v", st)
	}
	if strings.Contains(r.log.String(), testkit.Secret) {
		t.Error("log carries the secret")
	}
}

// B24, gh part: with a held HTTP connection, a gh call that never returns
// and a writer slower than the deadline, each step ends at its deadline,
// Close stays inside the three-step budget, and what gh returns after the
// cancel never reaches the hub.
func TestShutdownWithHungGH(t *testing.T) {
	const step = 300 * time.Millisecond
	release, wrote := make(chan struct{}), make(chan struct{})
	slow := func(path string, b []byte) error {
		<-release
		defer close(wrote)
		return daemon.WriteState(path, b)
	}
	state := stateIn(t)
	r := startPolling(t, state, daemon.Hooks{Write: slow, Step: step})
	sub := subscribe(t, r.d, "sha", tapsock.Request{Repo: testkit.Repo, SHA: testkit.SHA})
	postRun(t, r.d, "requested-1", testkit.Fixture(t, "requested.payload.json"))
	sub.lines(t, 1)

	entered, unblock := make(chan struct{}), make(chan struct{})
	r.gh.set(func(context.Context, string) (sysexec.Result, error) {
		close(entered)
		<-unblock // ignores the cancel, like a gh stuck in a keyring read
		return ghReply(200, restRun(t, "completed")), nil
	})
	go func() { r.tick <- testkit.Now }()
	<-entered

	held := holdConnection(t, r.d)
	defer held.Close()

	began := time.Now()
	if err := r.d.Close(); err == nil {
		t.Error("Close reported no overrun")
	}
	took := time.Since(began)
	if took < 2*step || took > 3*step+time.Second {
		t.Errorf("Close took %s, want two overruns of %s and under three", took, step)
	}
	for _, s := range []string{`step="stop intake"`, `step="final snapshot"`} {
		if r.log.count(s) != 1 {
			t.Errorf("no overrun line for %s: %s", s, r.log)
		}
	}
	if r.log.count(`step=close`) != 0 {
		t.Errorf("step 3 overran: %s", r.log)
	}
	close(unblock)
	close(release)
	<-wrote
	time.Sleep(quiet)
	st := reconcileStatus(t, r.d)
	if st.Recovered != 0 || st.Calls != 0 {
		t.Errorf("a result returned after the cancel reached the hub: %+v", st)
	}
	b, err := os.ReadFile(state)
	if err != nil || strings.Contains(string(b), `"completed"`) {
		t.Errorf("snapshot holds the polled result: %s, %v", b, err)
	}
}

// B25, poll part: a poll that finds nothing new writes nothing; one that
// finds a transition makes the next interval write.
func TestFlushLoopPolls(t *testing.T) {
	tick, ticked := make(chan time.Time), make(chan struct{})
	var writes atomic.Int32
	r := startPolling(t, stateIn(t), daemon.Hooks{
		Tick:      tick,
		AfterTick: func() { ticked <- struct{}{} },
		Write: func(path string, b []byte) error {
			writes.Add(1)
			return daemon.WriteState(path, b)
		},
	})
	flush := func() {
		t.Helper()
		select {
		case tick <- time.Time{}:
		case <-time.After(5 * time.Second):
			t.Fatal("flush loop not listening")
		}
		<-ticked
	}
	subscribe(t, r.d, "sha", tapsock.Request{Repo: testkit.Repo, SHA: testkit.SHA})
	postRun(t, r.d, "requested-1", testkit.Fixture(t, "requested.payload.json"))
	flush()
	if n := writes.Load(); n != 1 {
		t.Fatalf("%d writes after a delivery", n)
	}

	r.gh.set(trackedRunAnswers(func() string { return restRun(t, "requested") }))
	for range 3 {
		r.poll(t)
		flush()
	}
	if n := writes.Load(); n != 1 {
		t.Errorf("%d writes after polls that changed nothing, want 1", n)
	}
	if st := reconcileStatus(t, r.d); st.Calls == 0 || st.State != "ok" {
		t.Fatalf("status %+v", st)
	}

	r.gh.set(trackedRunAnswers(func() string { return restRun(t, "in_progress") }))
	r.poll(t)
	flush()
	if n := writes.Load(); n != 2 {
		t.Errorf("%d writes after a polled transition, want 2", n)
	}
}

// holdConnection starts a delivery whose body never finishes, which keeps
// http.Shutdown waiting.
func holdConnection(t *testing.T, d *daemon.Daemon) net.Conn {
	t.Helper()
	held, err := net.Dial("tcp", d.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintf(held, "POST /webhook HTTP/1.1\r\nHost: %s\r\nContent-Length: 4096\r\n\r\n{", d.Addr())
	time.Sleep(100 * time.Millisecond) // let the server read the headers
	return held
}
