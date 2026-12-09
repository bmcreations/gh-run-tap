package daemon_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/daemon"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/secret"
	"github.com/bmcreations/gh-run-tap/internal/tapsock"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

func TestMain(m *testing.M) { os.Exit(testkit.Main(m)) }

// quiet is how long a test waits to be sure no further line arrives.
const quiet = 200 * time.Millisecond

func start(t *testing.T) *daemon.Daemon {
	t.Helper()
	d, err := daemon.Start(daemon.Config{
		Secret:     testkit.Secret,
		Port:       0,
		SocketPath: filepath.Join(testkit.SocketDir(t), "tap.sock"),
		Logger:     testkit.Logger(),
		Now:        testkit.Clock(testkit.Now),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := d.Close(ctx); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	return d
}

func post(t *testing.T, d *daemon.Daemon, event, guid string, body []byte, sign string) int {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, "http://"+d.Addr().String()+"/webhook", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-GitHub-Event", event)
	req.Header.Set("X-GitHub-Delivery", guid)
	req.Header.Set("X-Hub-Signature-256", sign)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

func postRun(t *testing.T, d *daemon.Daemon, guid string, body []byte) {
	t.Helper()
	if code := post(t, d, "workflow_run", guid, body, testkit.Sign(testkit.Secret, body)); code != http.StatusAccepted {
		t.Fatalf("POST %s = %d", guid, code)
	}
}

type subscriber struct {
	name string
	req  tapsock.Request
	c    *tapsock.Client
}

func subscribe(t *testing.T, d *daemon.Daemon, name string, req tapsock.Request) *subscriber {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := tapsock.Dial(ctx, d.SocketPath())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	req.Op = "subscribe"
	if _, err := c.Do(ctx, req, nil); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return &subscriber{name: name, req: req, c: c}
}

// lines reads exactly n event lines, then checks that nothing more comes.
func (s *subscriber) lines(t *testing.T, n int) []string {
	t.Helper()
	var got []string
	timeout := time.After(5 * time.Second)
	for len(got) < n {
		select {
		case m := <-s.c.Messages():
			testkit.Record([]byte(m.Type))
			if m.Type != "event" {
				t.Fatalf("%s: unexpected %s", s.name, m.Type)
			}
			testkit.Record([]byte(m.Event.Line))
			got = append(got, m.Event.Line)
		case <-timeout:
			t.Fatalf("%s: got %d lines %q, want %d", s.name, len(got), got, n)
		}
	}
	select {
	case m := <-s.c.Messages():
		t.Fatalf("%s: extra %s line %+v", s.name, m.Type, m.Event)
	case <-time.After(quiet):
	}
	return got
}

func allSubscribers(t *testing.T, d *daemon.Daemon) []*subscriber {
	return []*subscriber{
		subscribe(t, d, "sha", tapsock.Request{Repo: testkit.Repo, SHA: testkit.SHA}),
		subscribe(t, d, "prefix", tapsock.Request{Repo: "Octo-Org/Octo-Repo", SHA: testkit.SHA[:7]}),
		subscribe(t, d, "pr", tapsock.Request{Repo: testkit.Repo, PR: testkit.PR}),
		subscribe(t, d, "workflow", tapsock.Request{Repo: testkit.Repo, Workflow: testkit.Workflow}),
		subscribe(t, d, "other", tapsock.Request{Repo: testkit.Repo, SHA: "deadbeef"}),
	}
}

// Check 4: each signed octokit fixture reaches the SHA, SHA prefix and
// workflow subscribers as exactly the expected line, the PR subscriber only
// when the payload lists the PR, and the other subscriber not at all.
func TestFixturesReachSubscribers(t *testing.T) {
	cases := []struct {
		fixture string
		body    func(t testing.TB) []byte
		line    string
		pr      bool
	}{
		{"requested.payload.json", nil, "test requested " + testkit.RunURL, false},
		{"requested.with-conclusion.payload.json", nil, "test requested " + testkit.RunURL, false},
		{"in_progress (derived)", testkit.InProgress, "test in_progress " + testkit.RunURL, false},
		{"completed.payload.json", nil, "test completed/success " + testkit.RunURL, false},
		{"completed.with-pull-requests.payload.json", nil, "test completed/success " + testkit.RunURL, true},
	}
	for i, c := range cases {
		t.Run(c.fixture, func(t *testing.T) {
			d := start(t)
			subs := allSubscribers(t, d)
			body := []byte(nil)
			if c.body != nil {
				body = c.body(t)
			} else {
				body = testkit.Fixture(t, c.fixture)
			}
			postRun(t, d, "guid-"+strconv.Itoa(i), body)
			for _, s := range subs {
				want := 1
				switch s.name {
				case "other":
					want = 0
				case "pr":
					if !c.pr {
						want = 0
					}
				}
				got := s.lines(t, want)
				if want == 1 && got[0] != c.line {
					t.Errorf("%s got %q, want %q", s.name, got[0], c.line)
				}
			}
		})
	}
}

// Check 4 and 5 over HTTP: a run's states arrive in order; a repeated
// delivery, an older state and a superseded attempt are dropped and counted.
func TestRunLifecycle(t *testing.T) {
	d := start(t)
	s := subscribe(t, d, "sha", tapsock.Request{Repo: testkit.Repo, SHA: testkit.SHA[:12]})

	requested := testkit.Fixture(t, "requested.payload.json")
	completed := testkit.Fixture(t, "completed.payload.json")
	postRun(t, d, "g1", requested)
	postRun(t, d, "g1", requested) // same GUID
	postRun(t, d, "g2", testkit.InProgress(t))
	postRun(t, d, "g3", completed)
	postRun(t, d, "g4", testkit.InProgress(t)) // older than completed
	attempt2 := testkit.Mutate(t, requested, func(p map[string]any) {
		testkit.Run(p)["run_attempt"] = 2
		testkit.Run(p)["updated_at"] = "2020-10-05T16:35:00Z"
	})
	postRun(t, d, "g5", attempt2)
	postRun(t, d, "g6", completed) // attempt 1 after attempt 2
	stale := testkit.Mutate(t, completed, func(p map[string]any) {
		testkit.Run(p)["id"] = 1
		testkit.Run(p)["updated_at"] = "2020-10-03T16:00:00Z"
	})
	postRun(t, d, "g7", stale)

	got := s.lines(t, 4)
	want := []string{
		"test requested " + testkit.RunURL,
		"test in_progress " + testkit.RunURL,
		"test completed/success " + testkit.RunURL,
		"test requested (attempt 2) " + testkit.RunURL,
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("line %d = %q, want %q", i, got[i], want[i])
		}
	}
	r := d.Hub.Status().Rejections
	for name, n := range map[string]uint64{hub.CountDuplicate: 1, hub.CountStale: 1, hub.CountSuperseded: 2} {
		if r[name] != n {
			t.Errorf("%s = %d, want %d (all %v)", name, r[name], n, r)
		}
	}
}

// Checks 1, 2 and 8 end to end: rejected requests and pings reach no
// subscriber, and the counters show up in status.
func TestRejectionsAndPingReachNobody(t *testing.T) {
	d := start(t)
	s := subscribe(t, d, "workflow", tapsock.Request{Repo: testkit.Repo, Workflow: testkit.Workflow})
	body := testkit.Fixture(t, "completed.payload.json")
	sig := testkit.Sign(testkit.Secret, body)

	bad := append([]byte(nil), body...)
	bad[10] ^= 1
	if code := post(t, d, "workflow_run", "r1", bad, sig); code != http.StatusUnauthorized {
		t.Errorf("tampered body = %d", code)
	}
	if code := post(t, d, "workflow_run", "r2", body, testkit.Sign("another-synthetic-secret-0123456789", body)); code != http.StatusUnauthorized {
		t.Errorf("wrong secret = %d", code)
	}
	ping := []byte(`{"zen":"Keep it logically awesome.","hook_id":1}`)
	if code := post(t, d, "ping", "r3", ping, testkit.Sign(testkit.Secret, ping)); code != http.StatusOK {
		t.Errorf("ping = %d", code)
	}
	s.lines(t, 0)

	st := d.Hub.Status()
	if st.Rejections[hub.CountSignature] != 2 {
		t.Errorf("signature = %d", st.Rejections[hub.CountSignature])
	}
	if st.LastPingAt == nil || !st.LastPingAt.Equal(testkit.Now) {
		t.Errorf("last_ping_at = %v", st.LastPingAt)
	}
	if st.LastDeliveryAt == nil {
		t.Error("last_delivery_at not set by the ping")
	}
}

// Check 9: Start refuses an empty or short secret before binding anything.
func TestStartRefusesWeakSecret(t *testing.T) {
	for _, s := range []string{"", "0123456789012345678901234567890"} {
		_, err := daemon.Start(daemon.Config{
			Secret:     s,
			SocketPath: filepath.Join(testkit.SocketDir(t), "tap.sock"),
			Logger:     testkit.Logger(),
		})
		if err == nil {
			t.Fatalf("started with a %d-character secret", len(s))
		}
		if len(s) > 0 && !errors.Is(err, secret.ErrTooShort) {
			t.Errorf("err = %v", err)
		}
	}
}

// Close stops both listeners, removes the socket and ends client
// connections.
func TestCloseCleansUp(t *testing.T) {
	path := filepath.Join(testkit.SocketDir(t), "tap.sock")
	d, err := daemon.Start(daemon.Config{Secret: testkit.Secret, SocketPath: path, Logger: testkit.Logger(), Now: testkit.Clock(testkit.Now)})
	if err != nil {
		t.Fatal(err)
	}
	s := subscribe(t, d, "sha", tapsock.Request{Repo: testkit.Repo, SHA: testkit.SHA})
	addr := d.Addr().String()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := d.Close(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-s.c.Done():
	case <-ctx.Done():
		t.Fatal("client connection survived Close")
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("socket file left behind: %v", err)
	}
	if _, err := http.Get("http://" + addr + "/webhook"); err == nil {
		t.Error("receiver still answering after Close")
	}
}

// Check 9: everything the socket sends during a run (hello, subscribe reply,
// event, list and status) is captured raw for the leak scan, and none of it
// holds the secret.
func TestSocketCarriesNoSecret(t *testing.T) {
	d := start(t)
	nc, err := net.Dial("unix", d.SocketPath())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	r := bufio.NewReader(nc)
	read := func() string {
		t.Helper()
		nc.SetReadDeadline(time.Now().Add(5 * time.Second))
		b, err := r.ReadBytes('\n')
		if err != nil {
			t.Fatal(err)
		}
		testkit.Record(b)
		if strings.Contains(string(b), testkit.Secret) {
			t.Fatalf("socket line holds the secret: %s", b)
		}
		return string(b)
	}
	send := func(line string) {
		t.Helper()
		if _, err := nc.Write([]byte(line + "\n")); err != nil {
			t.Fatal(err)
		}
	}
	read() // hello
	send(`{"op":"subscribe","repo":"octo-org/octo-repo","sha":"3484a3f"}`)
	read()
	postRun(t, d, "g1", testkit.Fixture(t, "completed.payload.json"))
	if l := read(); !strings.Contains(l, `"type":"event"`) {
		t.Fatalf("want event, got %s", l)
	}
	send(`{"op":"list"}`)
	read()
	send(`{"op":"status"}`)
	read()
}
