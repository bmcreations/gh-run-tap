package tapclient_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/tapclient"
	"github.com/bmcreations/gh-run-tap/internal/tapsock"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

func TestMain(m *testing.M) { os.Exit(testkit.Main(m)) }

func socketPath(t *testing.T) string {
	return filepath.Join(testkit.SocketDir(t), "tap.sock")
}

func listen(t *testing.T, path string, h *hub.Hub) *tapsock.Server {
	t.Helper()
	s, err := tapsock.Listen(path, h, testkit.Logger())
	if err != nil {
		t.Fatal(err)
	}
	go s.Serve()
	t.Cleanup(func() { s.Close() })
	return s
}

func startDaemon(t *testing.T, path string) (*tapsock.Server, *hub.Hub) {
	t.Helper()
	h := hub.New(testkit.Clock(testkit.Now))
	return listen(t, path, h), h
}

// ev builds an event from a fixture. runID 0 keeps the fixture's id.
func ev(t *testing.T, name, guid string, runID int64, mut func(p map[string]any)) *event.Event {
	t.Helper()
	body := testkit.Mutate(t, testkit.Fixture(t, name), func(p map[string]any) {
		if runID != 0 {
			testkit.Run(p)["id"] = float64(runID)
		}
		if mut != nil {
			mut(p)
		}
	})
	e, err := event.Normalize(body, guid)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func failed(p map[string]any) { testkit.Run(p)["conclusion"] = "failure" }

type call struct {
	kind   string
	runID  int64
	action string
	subs   []string
	replay bool
	n      int
	sub    string
	stuck  int64
}

type recHandler struct{ ch chan call }

func newRec() *recHandler { return &recHandler{ch: make(chan call, 64)} }

func (r *recHandler) Run(e *event.Event, subs []string, replay bool) {
	r.ch <- call{kind: "run", runID: e.RunID, action: e.Action, subs: subs, replay: replay, stuck: e.StuckS}
}
func (r *recHandler) Gap(n int)         { r.ch <- call{kind: "gap", n: n} }
func (r *recHandler) Expired(id string) { r.ch <- call{kind: "expired", sub: id} }
func (r *recHandler) Down()             { r.ch <- call{kind: "down"} }

func (r *recHandler) next(t *testing.T) call {
	t.Helper()
	select {
	case c := <-r.ch:
		return c
	case <-time.After(5 * time.Second):
		t.Fatal("no handler call")
	}
	return call{}
}

func (r *recHandler) none(t *testing.T) {
	t.Helper()
	select {
	case c := <-r.ch:
		t.Fatalf("unexpected handler call %+v", c)
	case <-time.After(200 * time.Millisecond):
	}
}

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time  { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) set(t time.Time) { c.mu.Lock(); c.t = t; c.mu.Unlock() }

func startSession(t *testing.T, path string, h tapclient.Handler, now func() time.Time) *tapclient.Session {
	t.Helper()
	if now == nil {
		now = testkit.Clock(testkit.Now)
	}
	s := tapclient.New(tapclient.Options{
		SocketPath: path, Handler: h, Logger: testkit.Logger(), Now: now,
		BackoffBase: 10 * time.Millisecond, BackoffMax: 50 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); s.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("session did not stop")
		}
	})
	return s
}

func eventually(t *testing.T, what string, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !f() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A2: a restart keeps local ids and the original expires_at, drops a
// subscription that expired meanwhile, and passes on only replays newer than
// what the session has seen.
func TestResubscribeAfterRestart(t *testing.T) {
	path := socketPath(t)
	s1, h := startDaemon(t, path)
	h.Ingest(ev(t, "requested.payload.json", "a1", 1, nil))
	h.Ingest(ev(t, "requested.payload.json", "b1", 2, nil))
	clk := &clock{t: testkit.Now}
	rec := newRec()
	s := startSession(t, path, rec, clk.now)
	ctx := context.Background()

	keep, err := s.Subscribe(ctx, tapclient.Key{Repo: testkit.Repo, SHA: testkit.SHA}, tapclient.SubOptions{TTLMinutes: 30})
	if err != nil {
		t.Fatal(err)
	}
	if keep.ID != "s1" || len(keep.Replays) != 2 {
		t.Fatalf("subscribe = %+v", keep)
	}
	short, err := s.Subscribe(ctx, tapclient.Key{Repo: testkit.Repo, Workflow: testkit.Workflow}, tapclient.SubOptions{TTLMinutes: 1})
	if err != nil || short.ID != "s2" {
		t.Fatalf("second subscribe = %+v, %v", short, err)
	}

	clk.set(testkit.Now.Add(2 * time.Minute))
	s1.Close()
	if c := rec.next(t); c.kind != "down" {
		t.Fatalf("want down, got %+v", c)
	}
	h.Ingest(ev(t, "completed.payload.json", "b2", 2, nil))
	listen(t, path, h)

	if c := rec.next(t); c.kind != "gap" || c.n != 0 {
		t.Fatalf("want gap 0, got %+v", c)
	}
	if c := rec.next(t); c.kind != "expired" || c.sub != "s2" {
		t.Fatalf("want s2 expired, got %+v", c)
	}
	c := rec.next(t)
	if c.kind != "run" || c.runID != 2 || c.action != "completed" || !c.replay || len(c.subs) != 1 || c.subs[0] != "s1" {
		t.Fatalf("after restart = %+v", c)
	}
	rec.none(t)

	if n := h.Status().Subscriptions; n != 1 {
		t.Errorf("daemon subscriptions = %d, want 1", n)
	}
	_, subs, err := s.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 1 || subs[0].ID != "s1" || !subs[0].ExpiresAt.Equal(keep.ExpiresAt) {
		t.Errorf("list = %+v, want s1 expiring %v", subs, keep.ExpiresAt)
	}
}

// slowDaemon holds each subscribe reply until release is closed, and counts
// connections and unsubscribe requests.
type slowDaemon struct {
	release chan struct{}
	conns   atomic.Int32
	unsubs  chan string
	gap     atomic.Bool // send a gap line after each subscribe reply
}

func startSlowDaemon(t *testing.T, path string) *slowDaemon {
	t.Helper()
	d := &slowDaemon{release: make(chan struct{}), unsubs: make(chan string, 8)}
	l, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	exp := testkit.Now.Add(time.Hour).Format(time.RFC3339)
	go func() {
		for {
			nc, err := l.Accept()
			if err != nil {
				return
			}
			d.conns.Add(1)
			t.Cleanup(func() { nc.Close() })
			go func() {
				defer nc.Close()
				var mu sync.Mutex
				write := func(s string) { mu.Lock(); fmt.Fprintln(nc, s); mu.Unlock() }
				write(`{"type":"hello","v":1}`)
				sc := bufio.NewScanner(nc)
				for sc.Scan() {
					var req tapsock.Request
					json.Unmarshal(sc.Bytes(), &req)
					switch req.Op {
					case "subscribe":
						go func() {
							<-d.release
							write(`{"type":"ok","sub_id":"d1","expires_at":"` + exp + `","replayed":0}`)
							if d.gap.Load() {
								write(`{"type":"gap","dropped":3}`)
							}
						}()
					case "unsubscribe":
						d.unsubs <- req.SubID
						write(`{"type":"ok","removed":true}`)
					}
				}
			}()
		}
	}()
	return d
}

// A daemon overflow gap reaches only the subscriptions open: with only a
// wait's private one, the public Handler hears nothing.
func TestOverflowGapSkipsHandlerWithoutPublicSubs(t *testing.T) {
	path := socketPath(t)
	d := startSlowDaemon(t, path)
	d.gap.Store(true)
	close(d.release)
	rec := newRec()
	s := startSession(t, path, rec, nil)
	res, err := tapclient.Wait(context.Background(), s, tapclient.WaitRequest{Key: shaKey, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Gap {
		t.Errorf("wait gap = false, want true")
	}
	rec.none(t)
}

// A3: a caller that gives up during Subscribe gets ctx.Err() at once. The
// connection stays up, and the session removes the daemon's subscription
// when the late reply lands.
func TestSubscribeCancelKeepsConnection(t *testing.T) {
	path := socketPath(t)
	d := startSlowDaemon(t, path)
	rec := newRec()
	s := startSession(t, path, rec, nil)
	eventually(t, "connection", s.Connected)

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() {
		_, err := s.Subscribe(ctx, tapclient.Key{Repo: testkit.Repo, SHA: testkit.SHA}, tapclient.SubOptions{})
		errc <- err
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-errc:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Subscribe = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Subscribe did not return on cancel")
	}
	close(d.release)
	select {
	case id := <-d.unsubs:
		if id != "d1" {
			t.Errorf("unsubscribed %q, want d1", id)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the late subscription was not removed")
	}
	if n := d.conns.Load(); n != 1 {
		t.Errorf("connections = %d, want 1 (no reconnect)", n)
	}
	if !s.Connected() {
		t.Error("connection closed by the cancel")
	}
	rec.none(t)
}

// Dial reports a refused connection as a *ReplyError, so a caller can tell
// too_many_connections from a missing socket.
func TestDialRefusalIsTyped(t *testing.T) {
	path := socketPath(t)
	l, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		nc, err := l.Accept()
		if err != nil {
			return
		}
		fmt.Fprintln(nc, `{"type":"error","code":"too_many_connections","message":"32 connections open"}`)
		nc.Close()
	}()
	s := tapclient.New(tapclient.Options{SocketPath: path, Logger: testkit.Logger()})
	err = s.Connect(context.Background())
	var re *tapsock.ReplyError
	if !errors.As(err, &re) || re.Code != "too_many_connections" {
		t.Fatalf("Connect = %v, want a too_many_connections ReplyError", err)
	}
	if errors.Is(err, tapclient.ErrUnreachable) {
		t.Error("a refusal is reported as unreachable")
	}

	missing := tapclient.New(tapclient.Options{SocketPath: filepath.Join(filepath.Dir(path), "none.sock"), Logger: testkit.Logger()})
	if err := missing.Connect(context.Background()); !errors.Is(err, tapclient.ErrUnreachable) {
		t.Errorf("Connect to a missing socket = %v, want ErrUnreachable", err)
	}
}

func TestKeyValidate(t *testing.T) {
	for _, k := range []tapclient.Key{
		{Repo: testkit.Repo},
		{Repo: testkit.Repo, SHA: testkit.SHA, PR: 1},
		{Repo: "nope", SHA: testkit.SHA},
		{Repo: testkit.Repo, SHA: "abc"},
		{Repo: testkit.Repo, SHA: "zzzzzzz"},
		{Repo: testkit.Repo, PR: -1},
		{Repo: testkit.Repo, Workflow: "\x00\x1b"},
	} {
		if err := k.Validate(); !errors.Is(err, tapclient.ErrBadKey) {
			t.Errorf("Validate(%+v) = %v, want ErrBadKey", k, err)
		}
	}
	for _, k := range []tapclient.Key{
		{Repo: testkit.Repo, SHA: testkit.SHA[:7]},
		{Repo: "Octo-Org/Octo-Repo", SHA: "ABCDEF0"},
		{Repo: testkit.Repo, PR: 7},
		{Repo: testkit.Repo, Workflow: testkit.Workflow},
	} {
		if err := k.Validate(); err != nil {
			t.Errorf("Validate(%+v) = %v", k, err)
		}
	}
}

// stuckRun makes run 1 stuck in h: a poll at the hub's now confirms the
// state unchanged since 20 minutes earlier, then the reconciler's end of
// cycle fires the notice.
func stuckRun(t *testing.T, h *hub.Hub, now time.Time) {
	t.Helper()
	raw := testkit.RESTRun(t, testkit.Fixture(t, "completed.payload.json"), func(r map[string]any) {
		r["id"] = 1
		r["status"] = "queued"
		r["conclusion"] = nil
		r["updated_at"] = now.Add(-20 * time.Minute).UTC().Format(time.RFC3339)
	})
	e, err := event.FromRun(testkit.Repo, raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	h.ApplyPolled([]*event.Event{e}, hub.Found{})
	if res := h.FireStuck(time.Time{}); res.Fired+res.Unwatched != 1 {
		t.Fatalf("FireStuck = %+v", res)
	}
}

// B37: the replay filter lets a stuck notice through once for a mark the
// session already delivered unstuck, never twice, and a transition still
// outranks it. The cursor format does not change.
func TestStuckReplayDeliveredOnce(t *testing.T) {
	path := socketPath(t)
	clk := &clock{t: testkit.Now}
	h := hub.New(clk.now)
	s1 := listen(t, path, h)
	h.Ingest(ev(t, "requested.payload.json", "a1", 1, nil))
	rec := newRec()
	s := startSession(t, path, rec, clk.now)
	sub, err := s.Subscribe(context.Background(), tapclient.Key{Repo: testkit.Repo, SHA: testkit.SHA}, tapclient.SubOptions{TTLMinutes: 60})
	if err != nil || len(sub.Replays) != 1 || sub.Replays[0].StuckS != 0 {
		t.Fatalf("subscribe = %+v, %v", sub, err)
	}

	// The notice fires while the session is away; the reconnect replay
	// carries stuck_s and passes the filter once.
	s1.Close()
	if c := rec.next(t); c.kind != "down" {
		t.Fatalf("want down, got %+v", c)
	}
	clk.set(testkit.Now.Add(20 * time.Minute))
	stuckRun(t, h, clk.now())
	s2 := listen(t, path, h)
	if c := rec.next(t); c.kind != "gap" {
		t.Fatalf("want gap, got %+v", c)
	}
	if c := rec.next(t); c.kind != "run" || c.runID != 1 || !c.replay || c.stuck == 0 {
		t.Fatalf("stuck replay = %+v", c)
	}
	rec.none(t)

	// The same stuck replay after another reconnect is filtered.
	s2.Close()
	if c := rec.next(t); c.kind != "down" {
		t.Fatalf("want down, got %+v", c)
	}
	listen(t, path, h)
	if c := rec.next(t); c.kind != "gap" {
		t.Fatalf("want gap, got %+v", c)
	}
	rec.none(t)

	h.Ingest(ev(t, "completed.payload.json", "a2", 1, nil))
	if c := rec.next(t); c.kind != "run" || c.action != "completed" || c.replay || c.stuck != 0 {
		t.Fatalf("transition = %+v", c)
	}
}
