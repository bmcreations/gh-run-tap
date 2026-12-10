package daemon_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/daemon"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
	"github.com/bmcreations/gh-run-tap/internal/tapsock"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

// startPollingAt is startPolling with persistence at state, the clock now
// and a flush tick the test drives.
func startPollingAt(t *testing.T, state string, now func() time.Time, tick chan time.Time, ticked chan struct{}) *pollRig {
	t.Helper()
	r := &pollRig{gh: &ghStub{}, log: &logBuf{}, tick: make(chan time.Time), polled: make(chan struct{}, 1)}
	r.gh.set(func(context.Context, string) (sysexec.Result, error) { return ghReply(200, "[]"), nil })
	d, err := daemon.Start(daemon.WithHooks(daemon.Config{
		Secret:     testkit.Secret,
		SocketPath: filepath.Join(testkit.SocketDir(t), "tap.sock"),
		StatePath:  state,
		GH:         ghBinary(t),
		Environ:    []string{"PATH=/usr/bin", "GH_RUN_TAP_SECRET=" + testkit.Secret},
		Logger:     r.log.logger(),
		Now:        now,
	}, daemon.Hooks{
		Runner: r.gh, PollTick: r.tick, AfterPoll: func() { r.polled <- struct{}{} },
		Tick: tick, AfterTick: func() { ticked <- struct{}{} },
	}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	r.d = d
	return r
}

// B25, stuck part: a run tracked for 25 h on the fake clock, polled and
// flushed every hour, fires one stuck notice, and after a restart through
// the real write and restore path a 200 poll does not fire it again.
func TestStuckSurvivesRestart(t *testing.T) {
	state := stateIn(t)
	clock := &fakeClock{t: testkit.Now}
	tick, ticked := make(chan time.Time), make(chan struct{})
	flush := func() {
		t.Helper()
		select {
		case tick <- time.Time{}:
		case <-time.After(5 * time.Second):
			t.Fatal("flush loop not listening")
		}
		<-ticked
	}
	week := tapsock.Request{Repo: testkit.Repo, SHA: testkit.SHA, TTLMinutes: hub.MaxTTLMinutes}

	r := startPollingAt(t, state, clock.now, tick, ticked)
	sub := subscribe(t, r.d, "sha", week)
	postRun(t, r.d, "requested-1", testkit.Fixture(t, "requested.payload.json"))
	sub.lines(t, 1)
	r.gh.set(trackedRunAnswers(func() string { return restRun(t, "requested") }))
	for range 25 {
		clock.add(time.Hour)
		r.poll(t)
		flush()
	}
	got := sub.lines(t, 1)
	if !strings.HasPrefix(got[0], "test requested (stuck 1h1m) https://") {
		t.Fatalf("stuck lines %q", got)
	}
	if st := reconcileStatus(t, r.d); st.State != "ok" || st.Stuck != 1 {
		t.Fatalf("status %+v", st)
	}
	if err := r.d.Close(); err != nil {
		t.Fatal(err)
	}

	clock.add(time.Minute)
	r = startPollingAt(t, state, clock.now, tick, ticked)
	if p := persist(t, r.d); p.Loaded != hub.LoadedOK || p.RestoredRuns != 1 {
		t.Fatalf("persist %+v", p)
	}
	// 25 h 1 min from the poll's updated_at (a minute before the start) to
	// the restarted clock.
	rep := replay(t, r.d, week, 1)
	if !strings.HasPrefix(rep[0], "test requested (stuck 25h2m) (replay, ") {
		t.Errorf("replay after restart %q", rep)
	}
	sub = subscribe(t, r.d, "sha", week)
	r.gh.set(trackedRunAnswers(func() string { return restRun(t, "requested") }))
	r.poll(t)
	sub.lines(t, 0)
	if st := reconcileStatus(t, r.d); st.State != "ok" || st.Stuck != 0 || st.Calls == 0 {
		t.Errorf("status after restart %+v", st)
	}
}
