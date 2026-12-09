package onboard

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
	"github.com/bmcreations/gh-run-tap/internal/tapsock"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

type oneResult struct {
	res sysexec.Result
	err error
}

func (o oneResult) Run(context.Context, sysexec.Cmd) (sysexec.Result, error) { return o.res, o.err }

// call reads the status from --include output first, then from gh's
// "(HTTP NNN)" on stderr, and only then fails on the exit code.
func TestGHCall(t *testing.T) {
	for _, tc := range []struct {
		name   string
		res    sysexec.Result
		status int
		body   string
		err    string
	}{
		{"include with exit 1", sysexec.Result{
			Stdout:   []byte("HTTP/2.0 422 Unprocessable Entity\r\nContent-Type: application/json\r\n\r\n{\"message\":\"Validation Failed\"}"),
			Stderr:   []byte("gh: Validation Failed (HTTP 422)\n"),
			ExitCode: 1,
		}, 422, `{"message":"Validation Failed"}`, ""},
		{"include with LF only", sysexec.Result{
			Stdout: []byte("HTTP/1.1 200 OK\nContent-Type: application/json\n\n[]"),
		}, 200, "[]", ""},
		{"no include, stderr status", sysexec.Result{
			Stderr:   []byte("gh: Not Found (HTTP 404)\n"),
			ExitCode: 1,
		}, 404, "", ""},
		{"exit 1 with neither", sysexec.Result{
			Stderr:   []byte("error connecting to api.github.com\ncheck your internet connection"),
			ExitCode: 1,
		}, 0, "", "gh exited 1: error connecting to api.github.com"},
		{"exit 0 with no output", sysexec.Result{}, 0, "", "gh printed no HTTP status"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := gh{e: &Env{Runner: oneResult{res: tc.res}}, path: ghBin}
			r, err := g.call(context.Background(), "GET", "repos/o/r/hooks", nil)
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("err %v, want %q", err, tc.err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if r.status != tc.status || string(r.body) != tc.body {
				t.Errorf("got %d %q, want %d %q", r.status, r.body, tc.status, tc.body)
			}
		})
	}

	g := gh{e: &Env{Runner: oneResult{err: context.DeadlineExceeded}}, path: ghBin}
	if _, err := g.call(context.Background(), "GET", "x", nil); err == nil || !strings.Contains(err.Error(), "did not finish") {
		t.Errorf("timeout: %v", err)
	}
}

// S7 reads last_ping_at and last_ping_hook_id through a real Slice 1
// socket, so the JSON round trip keeps a ping that lands in the same
// second as the request.
func TestPingedRealSocket(t *testing.T) {
	sock := filepath.Join(testkit.SocketDir(t), "tap.sock")
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	hb := hub.New(func() time.Time { return now })
	srv, err := tapsock.Listen(sock, hb, testkit.Logger())
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve()
	t.Cleanup(func() { srv.Close() })

	start := now.Add(-3 * time.Millisecond)
	hb.RecordPing(4242)
	st, err := DefaultProbe(context.Background(), sock)
	if err != nil {
		t.Fatal(err)
	}
	if !pinged(st, 4242, start) {
		t.Fatalf("ping not seen: at %v id %v, start %v", st.LastPingAt, st.LastPingHookID, start)
	}
	if pinged(st, 4243, start) {
		t.Error("matched another hook id")
	}
	if pinged(st, 4242, now.Add(time.Millisecond)) {
		t.Error("matched a ping from before the request")
	}
}
