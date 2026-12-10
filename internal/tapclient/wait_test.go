package tapclient_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/tapclient"
	"github.com/bmcreations/gh-run-tap/internal/tapsock"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

var shaKey = tapclient.Key{Repo: testkit.Repo, SHA: testkit.SHA}

func waitFor(t *testing.T, s *tapclient.Session, r tapclient.WaitRequest) tapclient.WaitResult {
	t.Helper()
	if r.Key == (tapclient.Key{}) {
		r.Key = shaKey
	}
	if r.Timeout == 0 {
		r.Timeout = 5 * time.Second
	}
	if r.Settle == 0 {
		r.Settle = 100 * time.Millisecond
	}
	res, err := tapclient.Wait(context.Background(), s, r)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// later ingests e into h once the wait has its subscription.
func later(t *testing.T, h *hub.Hub, base int, events ...func()) {
	t.Helper()
	go func() {
		deadline := time.Now().Add(5 * time.Second)
		for h.Status().Subscriptions <= base && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		for _, f := range events {
			f()
		}
	}()
}

func ids(rs []tapclient.RunState) []int64 {
	var out []int64
	for _, r := range rs {
		out = append(out, r.RunID)
	}
	return out
}

func TestWaitSettledOnCachedRuns(t *testing.T) {
	path := socketPath(t)
	_, h := startDaemon(t, path)
	h.Ingest(ev(t, "completed.payload.json", "a1", 1, nil))
	s := startSession(t, path, nil, nil)

	start := time.Now()
	res := waitFor(t, s, tapclient.WaitRequest{})
	if res.Outcome != tapclient.OutcomeMatched || res.Reason != tapclient.UntilSettled || !res.Replay {
		t.Fatalf("wait = %+v, want matched settled replay", res)
	}
	if d := time.Since(start); d < 100*time.Millisecond {
		t.Errorf("returned after %v, before the settle window", d)
	}
	if res.Red != 0 || res.Pending != 0 || len(res.Changed) != 1 || len(res.Runs) != 1 || res.Daemon != "connected" {
		t.Errorf("wait = %+v", res)
	}
	if !strings.HasPrefix(res.Cursor, "v1.") {
		t.Errorf("cursor = %q", res.Cursor)
	}

	// The cursor covers every known state: the next call waits.
	res2 := waitFor(t, s, tapclient.WaitRequest{After: res.Cursor, Timeout: time.Second})
	if res2.Outcome != tapclient.OutcomeTimeout || len(res2.Changed) != 0 || len(res2.Runs) != 1 {
		t.Fatalf("follow-up = %+v, want timeout with the run known", res2)
	}
	if !strings.Contains(res2.Next, "nothing is outstanding") || strings.Contains(res2.Next, "again") {
		t.Errorf("follow-up next = %q, want nothing outstanding", res2.Next)
	}
	eventually(t, "wait subscriptions removed", func() bool { return h.Status().Subscriptions == 0 })
}

// A red state returns at once, without the settle window. The follow-up with
// the cursor settles on the remaining green run and still counts the red one.
func TestWaitRedThenSettle(t *testing.T) {
	path := socketPath(t)
	_, h := startDaemon(t, path)
	h.Ingest(ev(t, "requested.payload.json", "a1", 1, nil))
	h.Ingest(ev(t, "requested.payload.json", "b1", 2, nil))
	s := startSession(t, path, nil, nil)

	later(t, h, 0, func() { h.Ingest(ev(t, "completed.payload.json", "b2", 2, failed)) })
	red := waitFor(t, s, tapclient.WaitRequest{Settle: time.Hour})
	if red.Outcome != tapclient.OutcomeMatched || red.Reason != tapclient.ReasonRed {
		t.Fatalf("wait = %+v, want matched red", red)
	}
	if red.Red != 1 || red.Pending != 1 || len(red.Changed) != 1 || red.Changed[0].RunID != 2 || red.Replay {
		t.Errorf("wait = %+v", red)
	}
	if !strings.Contains(red.Next, "gh run view 2 --log-failed") || !strings.Contains(red.Next, "for the other runs") {
		t.Errorf("next = %q", red.Next)
	}

	eventually(t, "first wait removed", func() bool { return h.Status().Subscriptions == 0 })
	later(t, h, 0, func() { h.Ingest(ev(t, "completed.payload.json", "a2", 1, nil)) })
	green := waitFor(t, s, tapclient.WaitRequest{After: red.Cursor})
	if green.Outcome != tapclient.OutcomeMatched || green.Reason != tapclient.UntilSettled {
		t.Fatalf("follow-up = %+v, want matched settled", green)
	}
	if green.Red != 1 || green.Pending != 0 || len(green.Changed) != 1 || green.Changed[0].RunID != 1 {
		t.Errorf("follow-up = %+v, want red 1 and only run 1 changed", green)
	}
}

// With every known run completed, the red hint sends no follow-up call: its
// cursor would cover everything and the call could only time out.
func TestWaitRedNothingOutstanding(t *testing.T) {
	path := socketPath(t)
	_, h := startDaemon(t, path)
	h.Ingest(ev(t, "completed.payload.json", "a1", 1, failed))
	s := startSession(t, path, nil, nil)
	res := waitFor(t, s, tapclient.WaitRequest{})
	if res.Reason != tapclient.ReasonRed || res.Pending != 0 {
		t.Fatalf("wait = %+v, want red with nothing pending", res)
	}
	if !strings.Contains(res.Next, "nothing is outstanding") || strings.Contains(res.Next, "again") {
		t.Errorf("next = %q", res.Next)
	}
}

func TestWaitCompletedAndChange(t *testing.T) {
	path := socketPath(t)
	_, h := startDaemon(t, path)
	h.Ingest(ev(t, "requested.payload.json", "a1", 1, nil))
	s := startSession(t, path, nil, nil)

	// change: the cached requested state is new without a cursor.
	ch := waitFor(t, s, tapclient.WaitRequest{Until: tapclient.UntilChange})
	if ch.Outcome != tapclient.OutcomeMatched || ch.Reason != tapclient.UntilChange || !ch.Replay {
		t.Fatalf("change = %+v", ch)
	}

	// completed: in_progress is skipped, completed matches.
	eventually(t, "wait removed", func() bool { return h.Status().Subscriptions == 0 })
	later(t, h, 0,
		func() { h.Ingest(ev(t, "requested.payload.json", "a2", 1, inProgress)) },
		func() { h.Ingest(ev(t, "completed.payload.json", "a3", 1, nil)) })
	done := waitFor(t, s, tapclient.WaitRequest{Until: tapclient.UntilCompleted, After: ch.Cursor})
	if done.Outcome != tapclient.OutcomeMatched || done.Reason != tapclient.UntilCompleted || done.Replay {
		t.Fatalf("completed = %+v", done)
	}
	if len(done.Changed) != 1 || done.Changed[0].Action != "completed" {
		t.Errorf("changed = %+v", done.Changed)
	}
}

func inProgress(p map[string]any) {
	p["action"] = "in_progress"
	testkit.Run(p)["status"] = "in_progress"
	testkit.Run(p)["updated_at"] = "2020-10-05T16:33:30Z"
}

func TestWaitZeroRunsTimesOut(t *testing.T) {
	path := socketPath(t)
	startDaemon(t, path)
	s := startSession(t, path, nil, nil)
	res := waitFor(t, s, tapclient.WaitRequest{Timeout: time.Second})
	if res.Outcome != tapclient.OutcomeTimeout || res.Runs == nil || len(res.Runs) != 0 || res.Changed == nil {
		t.Fatalf("wait = %+v, want timeout with empty runs", res)
	}
	if !strings.Contains(res.Next, "gh run list --commit "+testkit.SHA) {
		t.Errorf("next = %q", res.Next)
	}
}

// A reconnect during the call sets gap and the wait goes on.
func TestWaitSurvivesRestart(t *testing.T) {
	path := socketPath(t)
	s1, h := startDaemon(t, path)
	s := startSession(t, path, nil, nil)
	type out struct {
		res tapclient.WaitResult
		err error
	}
	c := make(chan out, 1)
	go func() {
		res, err := tapclient.Wait(context.Background(), s, tapclient.WaitRequest{Key: shaKey, Until: tapclient.UntilChange, Timeout: 5 * time.Second})
		c <- out{res, err}
	}()
	eventually(t, "wait subscribed", func() bool { return h.Status().Subscriptions == 1 })
	s1.Close()
	h2 := hub.New(testkit.Clock(testkit.Now))
	listen(t, path, h2)
	eventually(t, "wait re-sent", func() bool { return h2.Status().Subscriptions == 1 })
	h2.Ingest(ev(t, "requested.payload.json", "a1", 1, nil))
	o := <-c
	if o.err != nil || o.res.Outcome != tapclient.OutcomeMatched || !o.res.Gap || o.res.Replay {
		t.Fatalf("wait = %+v, %v, want matched with gap", o.res, o.err)
	}
}

// A3 for Wait: a cancelled call returns cancelled, the daemon's count
// returns to its earlier value, and the connection stays up.
func TestWaitCancelKeepsConnection(t *testing.T) {
	path := socketPath(t)
	_, h := startDaemon(t, path)
	rec := newRec()
	s := startSession(t, path, rec, nil)
	if _, err := s.Subscribe(context.Background(), shaKey, tapclient.SubOptions{}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := make(chan tapclient.WaitResult, 1)
	go func() {
		res, _ := tapclient.Wait(ctx, s, tapclient.WaitRequest{Key: shaKey})
		c <- res
	}()
	eventually(t, "wait subscribed", func() bool { return h.Status().Subscriptions == 2 })
	cancel()
	if res := <-c; res.Outcome != tapclient.OutcomeCancelled {
		t.Fatalf("wait = %+v, want cancelled", res)
	}
	eventually(t, "wait unsubscribed", func() bool { return h.Status().Subscriptions == 1 })
	if !s.Connected() {
		t.Error("the cancel closed the connection")
	}
	rec.none(t)
}

func TestWaitRefusesBadRequests(t *testing.T) {
	path := socketPath(t)
	_, h := startDaemon(t, path)
	s := startSession(t, path, nil, nil)
	for name, tc := range map[string]struct {
		r   tapclient.WaitRequest
		err error
	}{
		"no key":        {tapclient.WaitRequest{Key: tapclient.Key{Repo: testkit.Repo}}, tapclient.ErrBadKey},
		"until":         {tapclient.WaitRequest{Key: shaKey, Until: "forever"}, tapclient.ErrBadWait},
		"short timeout": {tapclient.WaitRequest{Key: shaKey, Timeout: time.Millisecond}, tapclient.ErrBadWait},
		"long timeout":  {tapclient.WaitRequest{Key: shaKey, Timeout: 2 * time.Hour}, tapclient.ErrBadWait},
		"not a cursor":  {tapclient.WaitRequest{Key: shaKey, After: "abc"}, tapclient.ErrBadCursor},
		"bad base64":    {tapclient.WaitRequest{Key: shaKey, After: "v1.!!!"}, tapclient.ErrBadCursor},
		"too long":      {tapclient.WaitRequest{Key: shaKey, After: "v1." + strings.Repeat("A", 2100)}, tapclient.ErrBadCursor},
	} {
		if _, err := tapclient.Wait(context.Background(), s, tc.r); !errors.Is(err, tc.err) {
			t.Errorf("%s: Wait = %v, want %v", name, err, tc.err)
		}
	}
	if n := h.Status().Subscriptions; n != 0 {
		t.Errorf("a refused wait subscribed: %d", n)
	}
}

// B37: a stuck notice is not a change. A wait for a change times out with
// nothing changed, counts the run as stuck, carries stuck_s in runs, and
// says so in next; the cursor still parses on the next call.
func TestWaitStuckIsNotAChange(t *testing.T) {
	path := socketPath(t)
	clk := &clock{t: testkit.Now}
	h := hub.New(clk.now)
	listen(t, path, h)
	h.Ingest(ev(t, "requested.payload.json", "a1", 1, nil))
	s := startSession(t, path, nil, clk.now)

	first := waitFor(t, s, tapclient.WaitRequest{Until: tapclient.UntilChange})
	if first.Outcome != tapclient.OutcomeMatched || first.Stuck != 0 {
		t.Fatalf("first wait = %+v", first)
	}
	eventually(t, "first wait removed", func() bool { return h.Status().Subscriptions == 0 })

	clk.set(testkit.Now.Add(20 * time.Minute))
	later(t, h, 0, func() { stuckRun(t, h, clk.now()) })
	res := waitFor(t, s, tapclient.WaitRequest{Until: tapclient.UntilChange, After: first.Cursor, Timeout: time.Second})
	if res.Outcome != tapclient.OutcomeTimeout || len(res.Changed) != 0 || res.Pending != 1 || res.Stuck != 1 {
		t.Fatalf("wait = %+v, want a timeout with one stuck run", res)
	}
	if r := res.Runs[0]; r.StuckS != 1200 || r.PolledAt == nil || !r.PolledAt.Equal(clk.now()) {
		t.Errorf("run = %+v", r)
	}
	want := "1 run(s) not completed yet, 1 unchanged for over the stuck threshold; timeout means not yet, not failure. Call wait again with after set to cursor."
	if res.Next != want {
		t.Errorf("next = %q\nwant %q", res.Next, want)
	}

	// The stuck replay is not new to the cursor either.
	eventually(t, "second wait removed", func() bool { return h.Status().Subscriptions == 0 })
	again := waitFor(t, s, tapclient.WaitRequest{Until: tapclient.UntilChange, After: res.Cursor, Timeout: time.Second})
	if again.Outcome != tapclient.OutcomeTimeout || len(again.Changed) != 0 || again.Stuck != 1 || !strings.HasPrefix(again.Cursor, "v1.") {
		t.Fatalf("follow-up = %+v", again)
	}
}

// B38: a cursor from before slice 4 still parses. preSlice is what
// origin/main (a6181e7, cursor.go unchanged since slice 2) returned for a
// wait on run 1 requested; it covers run 1, so the stuck notice that
// follows is not a change.
func TestPreSliceCursor(t *testing.T) {
	const preSlice = "v1.AQEBAQA"
	path := socketPath(t)
	clk := &clock{t: testkit.Now}
	h := hub.New(clk.now)
	listen(t, path, h)
	h.Ingest(ev(t, "requested.payload.json", "a1", 1, nil))
	clk.set(testkit.Now.Add(20 * time.Minute))
	stuckRun(t, h, clk.now())
	s := startSession(t, path, nil, clk.now)
	res := waitFor(t, s, tapclient.WaitRequest{Until: tapclient.UntilChange, After: preSlice, Timeout: time.Second})
	if res.Outcome != tapclient.OutcomeTimeout || len(res.Changed) != 0 || res.Stuck != 1 || res.Cursor != preSlice {
		t.Fatalf("wait = %+v", res)
	}
}

// A stuck notice that lands while a settled wait is open neither matches
// the wait nor counts as a change. The settle window itself only opens once
// every known run is completed, and a stuck notice only names a run that is
// not, so the notice cannot fall inside it. The notice updates the run in
// place, and the run keeps its replay flag and the replay part of its line.
func TestWaitSettledStuckNotice(t *testing.T) {
	path := socketPath(t)
	clk := &clock{t: testkit.Now}
	h := hub.New(clk.now)
	listen(t, path, h)
	h.Ingest(ev(t, "requested.payload.json", "a1", 1, nil))
	h.Ingest(ev(t, "completed.payload.json", "b1", 2, nil))
	s := startSession(t, path, nil, clk.now)

	clk.set(testkit.Now.Add(20 * time.Minute))
	later(t, h, 0, func() { stuckRun(t, h, clk.now()) })
	res := waitFor(t, s, tapclient.WaitRequest{Until: tapclient.UntilSettled, Timeout: time.Second})
	if res.Outcome != tapclient.OutcomeTimeout || len(res.Changed) != 0 || res.Pending != 1 || res.Stuck != 1 {
		t.Fatalf("wait = %+v, want a timeout with one stuck run", res)
	}
	var run1 *tapclient.RunState
	for i := range res.Runs {
		if res.Runs[i].RunID == 1 {
			run1 = &res.Runs[i]
		}
	}
	if run1 == nil {
		t.Fatalf("runs = %v, want run 1", ids(res.Runs))
	}
	if run1.StuckS != 1200 || !run1.Replay || !strings.Contains(run1.Line, " (stuck ") || !strings.Contains(run1.Line, " (replay, ") {
		t.Errorf("run 1 = %+v, want stuck and still a replay", *run1)
	}
}

// A plain replay of a state the wait holds as stuck clears stuck_s: after
// the notice, a poll moves updated_at, and the reconnect replay no longer
// carries it.
func TestWaitStuckClearedByReplay(t *testing.T) {
	path := socketPath(t)
	clk := &clock{t: testkit.Now}
	h := hub.New(clk.now)
	s1 := listen(t, path, h)
	h.Ingest(ev(t, "requested.payload.json", "a1", 1, nil))
	s := startSession(t, path, nil, clk.now)
	first := waitFor(t, s, tapclient.WaitRequest{Until: tapclient.UntilChange})
	eventually(t, "first wait removed", func() bool { return h.Status().Subscriptions == 0 })

	clk.set(testkit.Now.Add(20 * time.Minute))
	later(t, h, 0, func() {
		stuckRun(t, h, clk.now())
		raw := testkit.RESTRun(t, testkit.Fixture(t, "completed.payload.json"), func(r map[string]any) {
			r["id"] = 1
			r["status"] = "queued"
			r["conclusion"] = nil
			r["updated_at"] = clk.now().Add(-time.Minute).UTC().Format(time.RFC3339)
		})
		e, err := event.FromRun(testkit.Repo, raw, nil)
		if err != nil {
			t.Error(err)
			return
		}
		h.ApplyPolled([]*event.Event{e}, hub.Found{})
		s1.Close()
		s2, err := tapsock.Listen(path, h, testkit.Logger())
		if err != nil {
			t.Error(err)
			return
		}
		go s2.Serve()
		t.Cleanup(func() { s2.Close() })
	})
	res := waitFor(t, s, tapclient.WaitRequest{Until: tapclient.UntilChange, After: first.Cursor, Timeout: 2 * time.Second})
	if res.Outcome != tapclient.OutcomeTimeout || !res.Gap || res.Pending != 1 || res.Stuck != 0 {
		t.Fatalf("wait = %+v, want a timeout after a reconnect with nothing stuck", res)
	}
	if r := res.Runs[0]; r.StuckS != 0 || r.PolledAt != nil || strings.Contains(r.Line, "(stuck ") {
		t.Errorf("run = %+v, want the stuck fields cleared", r)
	}
}
