package tapsock_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/tapsock"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

func TestMain(m *testing.M) { os.Exit(testkit.Main(m)) }

func start(t *testing.T) (*tapsock.Server, *hub.Hub) {
	t.Helper()
	h := hub.New(testkit.Clock(testkit.Now))
	s, err := tapsock.Listen(filepath.Join(testkit.SocketDir(t), "d", "tap.sock"), h, testkit.Logger())
	if err != nil {
		t.Fatal(err)
	}
	go s.Serve()
	t.Cleanup(func() { s.Close() })
	return s, h
}

// raw is a socket client that sees exact lines and records them in the
// capture the leak scan reads.
type raw struct {
	nc net.Conn
	r  *bufio.Reader
}

func dialRaw(t *testing.T, path string) *raw {
	t.Helper()
	nc, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nc.Close() })
	return &raw{nc: nc, r: bufio.NewReaderSize(nc, 1<<20)}
}

func (c *raw) send(t *testing.T, line string) {
	t.Helper()
	if _, err := c.nc.Write([]byte(line + "\n")); err != nil {
		t.Fatal(err)
	}
}

func (c *raw) line(t *testing.T) map[string]any {
	t.Helper()
	c.nc.SetReadDeadline(time.Now().Add(5 * time.Second))
	b, err := c.r.ReadBytes('\n')
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	testkit.Record(b)
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("not JSON: %q", b)
	}
	return m
}

func TestHelloAndErrors(t *testing.T) {
	s, _ := start(t)
	c := dialRaw(t, s.Path())
	if m := c.line(t); m["type"] != "hello" || m["v"] != float64(1) {
		t.Fatalf("hello = %v", m)
	}
	for req, code := range map[string]string{
		`not json`:                                  "bad_request",
		`{"op":"subscribe","repo":"a/b","x":1}`:     "bad_request",
		`{"op":"dance"}`:                            "unknown_op",
		`{"op":"subscribe","repo":"a/b"}`:           "bad_request",
		`{"op":"subscribe","repo":"a/b","sha":"1"}`: "bad_request",
	} {
		c.send(t, req)
		if m := c.line(t); m["type"] != "error" || m["code"] != code {
			t.Errorf("%s -> %v, want %s", req, m, code)
		}
	}
	c.send(t, `{"op":"unsubscribe","sub_id":"s99"}`)
	if m := c.line(t); m["type"] != "ok" || m["removed"] != false {
		t.Errorf("unsubscribe unknown = %v", m)
	}
}

func TestRequestLineCap(t *testing.T) {
	s, _ := start(t)
	c := dialRaw(t, s.Path())
	c.line(t)
	c.send(t, `{"op":"list","sub_id":"`+strings.Repeat("a", tapsock.MaxReqLine)+`"}`)
	if m := c.line(t); m["code"] != "line_too_long" {
		t.Fatalf("got %v", m)
	}
	c.nc.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.r.ReadByte(); err == nil {
		t.Fatal("connection stayed open after an over-long line")
	}
}

// Check 11: the socket is mode 0600 in a 0700 directory.
func TestSocketMode(t *testing.T) {
	s, _ := start(t)
	fi, err := os.Stat(s.Path())
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode()&os.ModeSocket == 0 || fi.Mode().Perm() != 0o600 {
		t.Errorf("socket mode = %v", fi.Mode())
	}
	di, err := os.Stat(filepath.Dir(s.Path()))
	if err != nil {
		t.Fatal(err)
	}
	if di.Mode().Perm() != 0o700 {
		t.Errorf("dir mode = %v", di.Mode().Perm())
	}
}

func TestSecondDaemonRefusedAndStaleReplaced(t *testing.T) {
	s, _ := start(t)
	if _, err := tapsock.Listen(s.Path(), hub.New(nil), testkit.Logger()); err == nil {
		t.Fatal("a second daemon started on a live socket")
	}
	// A stale socket file with nobody listening is replaced.
	stale := filepath.Join(testkit.SocketDir(t), "tap.sock")
	l, err := net.Listen("unix", stale)
	if err != nil {
		t.Fatal(err)
	}
	l.(*net.UnixListener).SetUnlinkOnClose(false)
	l.Close()
	s2, err := tapsock.Listen(stale, hub.New(nil), testkit.Logger())
	if err != nil {
		t.Fatalf("stale socket not replaced: %v", err)
	}
	s2.Close()
	if _, err := os.Stat(stale); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Close left the socket file: %v", err)
	}
}

// Listen changes nothing it did not create: it refuses a loose directory
// without chmodding it, and refuses a path that is not a socket without
// removing it.
func TestListenLeavesForeignFilesAlone(t *testing.T) {
	loose := filepath.Join(testkit.SocketDir(t), "loose")
	if err := os.Mkdir(loose, 0o700); err != nil {
		t.Fatal(err)
	}
	os.Chmod(loose, 0o755)
	if _, err := tapsock.Listen(filepath.Join(loose, "tap.sock"), hub.New(nil), testkit.Logger()); err == nil {
		t.Error("Listen accepted a 0755 directory")
	}
	if fi, _ := os.Stat(loose); fi.Mode().Perm() != 0o755 {
		t.Errorf("dir mode changed to %v", fi.Mode().Perm())
	}

	file := filepath.Join(testkit.SocketDir(t), "tap.sock")
	if err := os.WriteFile(file, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := tapsock.Listen(file, hub.New(nil), testkit.Logger()); err == nil {
		t.Error("Listen accepted a regular file at the socket path")
	}
	if b, err := os.ReadFile(file); err != nil || string(b) != "keep" {
		t.Errorf("regular file at the socket path = %q, %v", b, err)
	}
}

// The lock refuses a second daemon even when the first one's socket file
// is gone, so the second cannot take over the path. Close releases it.
func TestLockRefusesSecondDaemon(t *testing.T) {
	s, _ := start(t)
	if err := os.Remove(s.Path()); err != nil {
		t.Fatal(err)
	}
	if _, err := tapsock.Listen(s.Path(), hub.New(nil), testkit.Logger()); err == nil || !strings.Contains(err.Error(), "lock") {
		t.Fatalf("second daemon = %v, want a lock error", err)
	}
	if _, err := os.Lstat(s.Path()); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("refused daemon left a socket file: %v", err)
	}
	s.Close()

	s2, err := tapsock.Listen(s.Path(), hub.New(nil), testkit.Logger())
	if err != nil {
		t.Fatalf("Listen after the first daemon closed: %v", err)
	}
	s2.Close()
}

// Check 11: the 33rd connection gets an error line and is closed.
func TestConnectionCap(t *testing.T) {
	s, h := start(t)
	for i := 0; i < tapsock.MaxConns; i++ {
		c := dialRaw(t, s.Path())
		if m := c.line(t); m["type"] != "hello" {
			t.Fatalf("conn %d: %v", i, m)
		}
	}
	extra := dialRaw(t, s.Path())
	if m := extra.line(t); m["type"] != "error" || m["code"] != "too_many_connections" {
		t.Fatalf("33rd = %v", m)
	}
	extra.nc.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := extra.r.ReadByte(); err == nil {
		t.Fatal("33rd connection stayed open")
	}
	if n := h.Status().Connections; n != tapsock.MaxConns {
		t.Errorf("connections = %d", n)
	}
}

// Check 11 over the socket: 33 subscriptions on one connection.
func TestSubscriptionCapOverSocket(t *testing.T) {
	s, _ := start(t)
	c := dialRaw(t, s.Path())
	c.line(t)
	for i := 1; i <= hub.SubsPerConn; i++ {
		c.send(t, fmt.Sprintf(`{"op":"subscribe","repo":"a/b","pr":%d}`, i))
		if m := c.line(t); m["type"] != "ok" {
			t.Fatalf("sub %d: %v", i, m)
		}
	}
	c.send(t, `{"op":"subscribe","repo":"a/b","pr":99}`)
	if m := c.line(t); m["code"] != "too_many_subscriptions" {
		t.Fatalf("33rd sub = %v", m)
	}
}

func fixtureEvent(t *testing.T, name, guid string) *event.Event {
	t.Helper()
	e, err := event.Normalize(testkit.Fixture(t, name), guid)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// Check 6 for a socket client: subscribing after the events returns them as
// event lines with replay set, right after the ok line.
func TestReplayAsEvents(t *testing.T) {
	s, h := start(t)
	h.Ingest(fixtureEvent(t, "requested.payload.json", "g1"))
	c := dialRaw(t, s.Path())
	c.line(t)
	c.send(t, `{"op":"subscribe","repo":"octo-org/octo-repo","sha":"3484a3fb","ttl_minutes":60}`)
	ok := c.line(t)
	if ok["type"] != "ok" || ok["replayed"] != float64(1) || ok["sub_id"] == "" {
		t.Fatalf("ok = %v", ok)
	}
	if ok["expires_at"] != testkit.Now.Add(time.Hour).Format(time.RFC3339) {
		t.Errorf("expires_at = %v", ok["expires_at"])
	}
	ev := c.line(t)
	if ev["type"] != "event" || ev["replay"] != true || ev["action"] != "requested" {
		t.Fatalf("replay = %v", ev)
	}
	if !strings.Contains(ev["line"].(string), "(replay, 6m old)") {
		t.Errorf("line = %v", ev["line"])
	}
	subs := ev["sub_ids"].([]any)
	if len(subs) != 1 || subs[0] != ok["sub_id"] {
		t.Errorf("sub_ids = %v", subs)
	}

	// A live event follows with replay false.
	h.Ingest(fixtureEvent(t, "completed.payload.json", "g2"))
	live := c.line(t)
	if live["type"] != "event" || live["replay"] != false || live["action"] != "completed" {
		t.Fatalf("live = %v", live)
	}
	// title is on the socket (spec section 3.1: socket only).
	if live["title"] == "" {
		t.Error("title missing from socket event")
	}

	c.send(t, `{"op":"subscribe","repo":"octo-org/octo-repo","pr":2}`)
	if m := c.line(t); m["note"] != tapsock.PRNote {
		t.Errorf("PR subscription note = %v", m["note"])
	}
}

func TestListAndStatus(t *testing.T) {
	s, h := start(t)
	h.Count(hub.CountSignature)
	c := dialRaw(t, s.Path())
	c.line(t)
	c.send(t, `{"op":"list"}`)
	m := c.line(t)
	if m["type"] != "list" {
		t.Fatalf("list = %v", m)
	}
	if subs, ok := m["subscriptions"].([]any); !ok || len(subs) != 0 {
		t.Errorf("subscriptions = %v", m["subscriptions"])
	}
	c.send(t, `{"op":"subscribe","repo":"octo-org/octo-repo","workflow":"test"}`)
	c.line(t)
	h.Ingest(fixtureEvent(t, "completed.payload.json", "g1"))
	c.line(t) // the live event
	c.send(t, `{"op":"status"}`)
	st := c.line(t)
	status := st["status"].(map[string]any)
	if st["type"] != "status" || status["rejections"].(map[string]any)["signature"] != float64(1) {
		t.Fatalf("status = %v", st)
	}
	for _, k := range []string{"started_at", "last_delivery_at", "last_ping_at", "last_ping_hook_id", "connections", "subscriptions", "cached_runs"} {
		if _, ok := status[k]; !ok {
			t.Errorf("status lacks %s", k)
		}
	}
	c.send(t, `{"op":"list"}`)
	l := c.line(t)
	runs := l["subscriptions"].([]any)[0].(map[string]any)["runs"].([]any)
	if len(runs) != 1 || runs[0].(map[string]any)["action"] != "completed" {
		t.Errorf("list runs = %v", runs)
	}
}

// Check 11: a reader that stops reading loses the oldest events and is told
// how many with gap lines; fan-out never blocks. Every event sent is either
// received or counted as dropped.
func TestSlowReaderGetsGap(t *testing.T) {
	s, h := start(t)
	c := dialRaw(t, s.Path())
	c.line(t)
	c.send(t, `{"op":"subscribe","repo":"a/b","sha":"abcdef0"}`)
	c.line(t)

	const sent = 3000
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 1; i <= sent; i++ {
			h.Ingest(&event.Event{
				Repo: "a/b", RunID: int64(i), Attempt: 1, Action: "requested", Status: "queued",
				Workflow: strings.Repeat("w", 80), SHA: "abcdef0" + strings.Repeat("0", 33), PRs: []int64{},
				UpdatedAt: testkit.Now, Delivery: "d" + strconv.Itoa(i), Line: strings.Repeat("x", 300),
			})
		}
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Ingest blocked on a reader that is not reading")
	}

	received, dropped, gaps := 0, 0, 0
	for received+dropped < sent {
		m := c.line(t)
		switch m["type"] {
		case "event":
			received++
		case "gap":
			gaps++
			dropped += int(m["dropped"].(float64))
		default:
			t.Fatalf("unexpected %v", m)
		}
	}
	if received+dropped != sent || gaps == 0 {
		t.Fatalf("received %d + dropped %d != %d (gaps %d)", received, dropped, sent, gaps)
	}
	t.Logf("received %d, dropped %d in %d gap lines", received, dropped, gaps)
}

func TestClientRoundTrip(t *testing.T) {
	s, h := start(t)
	h.Ingest(fixtureEvent(t, "requested.payload.json", "g1"))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cl, err := tapsock.Dial(ctx, s.Path())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var hooked string
	r, err := cl.Do(ctx, tapsock.Request{Op: "subscribe", Repo: testkit.Repo, SHA: testkit.SHA}, func(r *tapsock.Reply) { hooked = r.SubID })
	if err != nil {
		t.Fatal(err)
	}
	if hooked != r.SubID || len(r.Replays) != 1 || !r.Replays[0].Replay {
		t.Fatalf("reply = %+v hook %q", r, hooked)
	}
	_, err = cl.Do(ctx, tapsock.Request{Op: "subscribe", Repo: "bad"}, nil)
	var re *tapsock.ReplyError
	if !errors.As(err, &re) || re.Code != "bad_request" {
		t.Fatalf("err = %v", err)
	}
	h.Ingest(fixtureEvent(t, "completed.payload.json", "g2"))
	select {
	case m := <-cl.Messages():
		if m.Type != "event" || m.Event.Action != "completed" || m.Event.SubIDs[0] != r.SubID {
			t.Fatalf("message = %+v", m)
		}
	case <-ctx.Done():
		t.Fatal("no live event")
	}
	s.Close()
	select {
	case <-cl.Done():
	case <-ctx.Done():
		t.Fatal("client did not see the daemon close")
	}
	if _, err := cl.Do(ctx, tapsock.Request{Op: "list"}, nil); !errors.Is(err, tapsock.ErrClosed) {
		t.Fatalf("after close: %v", err)
	}
}

func TestExpiredLine(t *testing.T) {
	clock := testkit.Now
	h := hub.New(func() time.Time { return clock })
	s, err := tapsock.Listen(filepath.Join(testkit.SocketDir(t), "tap.sock"), h, testkit.Logger())
	if err != nil {
		t.Fatal(err)
	}
	go s.Serve()
	defer s.Close()
	c := dialRaw(t, s.Path())
	c.line(t)
	c.send(t, `{"op":"subscribe","repo":"a/b","pr":1,"ttl_minutes":1}`)
	id := c.line(t)["sub_id"]
	// The clock is read by Sweep in the test goroutine only after the
	// subscribe reply arrived.
	clock = clock.Add(2 * time.Minute)
	h.Sweep()
	if m := c.line(t); m["type"] != "expired" || m["sub_id"] != id {
		t.Fatalf("got %v", m)
	}
}
