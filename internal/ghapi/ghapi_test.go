package ghapi_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/bmcreations/gh-run-tap/internal/ghapi"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
)

type oneResult struct {
	res sysexec.Result
	err error
	got *sysexec.Cmd
}

func (o oneResult) Run(_ context.Context, c sysexec.Cmd) (sysexec.Result, error) {
	if o.got != nil {
		*o.got = c
	}
	return o.res, o.err
}

func TestArgs(t *testing.T) {
	got := ghapi.Args(ghapi.Request{
		Method: "GET", Path: "repos/o/r/actions/runs/1", JQ: "{id}",
		Headers: []string{`If-None-Match: "abc"`},
	})
	want := []string{"api", "--hostname", "github.com", "--method", "GET", "--include",
		"--jq", "{id}", "-H", `If-None-Match: "abc"`, "repos/o/r/actions/runs/1"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Args = %q\nwant %q", got, want)
	}
	got = ghapi.Args(ghapi.Request{Method: "POST", Path: "repos/o/r/hooks", Body: []byte{}})
	want = []string{"api", "--hostname", "github.com", "--method", "POST", "--include", "repos/o/r/hooks", "--input", "-"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Args with body = %q\nwant %q", got, want)
	}
}

// A 304 exits 1 with the status on stdout (slice 4 spec section 4.1); the
// status comes from stdout, and header names match in any case.
func TestDoReadsStatusAndHeaders(t *testing.T) {
	var got sysexec.Cmd
	c := ghapi.Client{Runner: oneResult{got: &got, res: sysexec.Result{
		Stdout: []byte("HTTP/2.0 304 Not Modified\r\nEtag: W/\"abc\"\r\nX-Ratelimit-Remaining: 4999\r\nx-ratelimit-reset: 1765270000\r\n\r\n"),
		Stderr: []byte("unexpected end of JSON input\n"), ExitCode: 1,
	}}, Path: "/bin/gh", Env: []string{"HOME=/h"}, MaxStdout: 1 << 10}
	r, err := c.Do(context.Background(), ghapi.Request{Method: "GET", Path: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != 304 || r.ExitCode != 1 || len(r.Body) != 0 {
		t.Errorf("reply %+v", r)
	}
	if r.Header.Get("ETag") != `W/"abc"` || r.Header.Get("x-ratelimit-remaining") != "4999" || r.Header.Get("X-RateLimit-Reset") != "1765270000" {
		t.Errorf("headers %v", r.Header)
	}
	if got.MaxStdout != 1<<10 || !reflect.DeepEqual(got.Env, []string{"HOME=/h"}) {
		t.Errorf("cmd %+v", got)
	}
}

func TestDoErrors(t *testing.T) {
	big := sysexec.Result{Stdout: []byte("HTTP/2.0 200 OK\n\n" + strings.Repeat("x", 100))}
	c := ghapi.Client{Runner: oneResult{res: big}, MaxStdout: 50}
	if _, err := c.Do(context.Background(), ghapi.Request{}); !errors.Is(err, ghapi.ErrTooLarge) {
		t.Errorf("over the cap: %v", err)
	}
	c = ghapi.Client{Runner: oneResult{res: sysexec.Result{Stderr: []byte("dial tcp: no route\nmore"), ExitCode: 1}}}
	_, err := c.Do(context.Background(), ghapi.Request{})
	var ns *ghapi.NoStatusError
	if !errors.As(err, &ns) || ns.ExitCode != 1 || err.Error() != "gh exited 1: dial tcp: no route" {
		t.Errorf("no status: %v", err)
	}
	c = ghapi.Client{Runner: oneResult{err: context.DeadlineExceeded}}
	if _, err := c.Do(context.Background(), ghapi.Request{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("runner error: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c = ghapi.Client{Runner: oneResult{res: sysexec.Result{Stdout: []byte("HTTP/2.0 200 OK\n\n{}")}}}
	if _, err := c.Do(ctx, ghapi.Request{}); !errors.Is(err, context.Canceled) {
		t.Errorf("a reply after the context ended is not used: %v", err)
	}
}

// B28 (environment part): the allowlist passes what is set, forces the
// five gh switches, and drops everything else.
func TestEnvAllowlist(t *testing.T) {
	env := ghapi.Env([]string{
		"HOME=/h", "PATH=/bin", "GH_TOKEN=t", "GH_RUN_TAP_SECRET=s", "GH_DEBUG=api",
		"GH_HOST=ghe.example", "GH_ENTERPRISE_TOKEN=e", "GH_PROMPT_DISABLED=0", "NO_COLOR=", "AWS_SECRET=x",
		"DBUS_SESSION_BUS_ADDRESS=unix:path=/run/bus",
	})
	want := []string{"HOME=/h", "PATH=/bin", "GH_TOKEN=t", "DBUS_SESSION_BUS_ADDRESS=unix:path=/run/bus",
		"GH_PROMPT_DISABLED=1", "GH_NO_UPDATE_NOTIFIER=1", "GH_SPINNER_DISABLED=1", "GH_TELEMETRY=false", "NO_COLOR=1"}
	if !reflect.DeepEqual(env, want) {
		t.Errorf("Env = %q\nwant %q", env, want)
	}
	if e := ghapi.Env(nil); e == nil || !slices.Contains(e, "NO_COLOR=1") {
		t.Errorf("Env(nil) = %v; must be non-nil so the child inherits nothing", e)
	}
}

// FirstLine cuts at a byte limit without splitting a rune.
func TestFirstLineBytes(t *testing.T) {
	got := ghapi.FirstLine([]byte(strings.Repeat("é", 150)+"\nsecond"), ghapi.MaxText)
	if len(got) > ghapi.MaxText || !utf8.ValidString(got) || !strings.HasSuffix(got, "…") {
		t.Errorf("FirstLine kept %d bytes, valid %v: %q", len(got), utf8.ValidString(got), got)
	}
	if got := ghapi.FirstLine([]byte("short\nsecond"), ghapi.MaxText); got != "short" {
		t.Errorf("short line %q", got)
	}
}
