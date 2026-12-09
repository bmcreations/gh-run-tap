package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/tapsock"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

// fixtureTitle is the display_title of the octokit fixtures. No surface
// may print it (Slice 2 spec section 8).
const fixtureTitle = "update actions/setup-node digest"

// syncBuf is a goroutine-safe buffer that also feeds the secret scan.
type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	testkit.Record(p)
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func (s *syncBuf) lines() []string {
	t := strings.TrimSuffix(s.String(), "\n")
	if t == "" {
		return nil
	}
	return strings.Split(t, "\n")
}

type tclock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *tclock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *tclock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// testHub returns a hub on a settable clock and points the commands'
// session at the same clock, with a short reconnect backoff.
func testHub(t *testing.T) (*hub.Hub, *tclock) {
	t.Helper()
	c := &tclock{t: testkit.Now}
	oldNow, oldBackoff := clockNow, backoffBase
	clockNow, backoffBase = c.now, 10*time.Millisecond
	t.Cleanup(func() { clockNow, backoffBase = oldNow, oldBackoff })
	return hub.New(c.now), c
}

func sockPath(t *testing.T) string {
	return filepath.Join(testkit.SocketDir(t), "tap.sock")
}

func serveHub(t *testing.T, path string, h *hub.Hub) *tapsock.Server {
	t.Helper()
	s, err := tapsock.Listen(path, h, testkit.Logger())
	if err != nil {
		t.Fatal(err)
	}
	go s.Serve()
	t.Cleanup(func() { s.Close() })
	return s
}

// fixture builds an event from a fixture; runID 0 keeps the fixture's.
func fixture(t *testing.T, name, guid string, runID int64, mut func(p map[string]any)) *event.Event {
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

func failure(p map[string]any) { testkit.Run(p)["conclusion"] = "failure" }

func inProgress(p map[string]any) {
	p["action"] = "in_progress"
	testkit.Run(p)["status"] = "in_progress"
}

func eventually(t *testing.T, what string, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !f() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func subsAre(t *testing.T, h *hub.Hub, n int) {
	t.Helper()
	eventually(t, fmt.Sprintf("%d daemon subscriptions", n), func() bool { return h.Status().Subscriptions == n })
}

type cmdFunc func(ctx context.Context, args []string, stdout, stderr io.Writer, log *slog.Logger) int

// cli is one in-process run of a command.
type cli struct {
	out, err *syncBuf
	code     chan int
	cancel   context.CancelFunc
}

func start(t *testing.T, f cmdFunc, args ...string) *cli {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	c := &cli{out: &syncBuf{}, err: &syncBuf{}, code: make(chan int, 1), cancel: cancel}
	log := slog.New(slog.NewTextHandler(c.err, nil))
	go func() { c.code <- f(ctx, args, c.out, c.err, log) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-c.code:
		case <-time.After(10 * time.Second):
			t.Error("command did not return after cancel")
		}
	})
	return c
}

func (c *cli) lines(t *testing.T, n int) []string {
	t.Helper()
	eventually(t, fmt.Sprintf("%d stdout lines (have %q)", n, c.out.String()), func() bool { return len(c.out.lines()) >= n })
	return c.out.lines()
}

func (c *cli) exit(t *testing.T) int {
	t.Helper()
	select {
	case code := <-c.code:
		c.code <- code // keep it for the cleanup
		return code
	case <-time.After(10 * time.Second):
		t.Fatalf("command did not exit; stdout %q stderr %q", c.out, c.err)
		return -1
	}
}

// clean fails when s holds the test secret or the fixture title.
func clean(t *testing.T, s string) {
	t.Helper()
	if strings.Contains(s, testkit.Secret) {
		t.Error("output holds the test secret")
	}
	if strings.Contains(s, fixtureTitle) {
		t.Error("output holds the fixture title")
	}
}

// runNow runs a command to completion in process.
func runNow(t *testing.T, f cmdFunc, args ...string) (int, string, string) {
	t.Helper()
	c := start(t, f, args...)
	code := c.exit(t)
	clean(t, c.out.String()+c.err.String())
	return code, c.out.String(), c.err.String()
}

// refusingDaemon accepts connections and refuses each one, or, with
// helloFirst, says hello and then refuses every request.
func refusingDaemon(t *testing.T, path string, helloFirst bool) {
	t.Helper()
	l, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			nc, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer nc.Close()
				if !helloFirst {
					fmt.Fprintln(nc, `{"type":"error","code":"too_many_connections","message":"32 connections open"}`)
					return
				}
				fmt.Fprintln(nc, `{"type":"hello","v":1}`)
				sc := bufio.NewScanner(nc)
				for sc.Scan() {
					fmt.Fprintln(nc, `{"type":"error","code":"too_many_subscriptions","message":"this connection holds 32 subscriptions"}`)
				}
			}()
		}
	}()
}

// child runs the command in a re-exec of the test binary, for signals and
// EPIPE.
func child(t *testing.T, args ...string) (*exec.Cmd, *bytes.Buffer) {
	t.Helper()
	cmd, out := command(t, testkit.Secret, args...)
	cmd.Stdout, cmd.Stderr = nil, nil
	cmd.Stderr = out
	return cmd, out
}

func exitCode(t *testing.T, err error) int {
	t.Helper()
	if err == nil {
		return 0
	}
	var ee *exec.ExitError
	if !errors.As(err, &ee) {
		t.Fatalf("wait: %v", err)
	}
	return ee.ExitCode()
}

func decode(t *testing.T, line string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(line), &m); err != nil {
		t.Fatalf("not JSON: %q: %v", line, err)
	}
	return m
}
