package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/t3adapter"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

// fakeThread is an obviously fake thread id. No test runs the real t3.
const fakeThread = "thread-fake-0001"

// fakeT3Script records each call's argv and environment and exits 0.
const fakeT3Script = `#!/bin/sh
d='%s'
n=$(/bin/cat "$d/count" 2>/dev/null || echo 0)
n=$((n+1))
echo "$n" > "$d/count"
for a in "$@"; do printf '%%s\n' "$a"; done > "$d/call-$n.argv"
/usr/bin/env > "$d/call-$n.env"
/bin/cat > "$d/call-$n.stdin"
exit 0
`

// t3Fakes points lookT3 at a fake t3 script, gives the child a fixed
// environment holding the test secret, and shortens the window. It
// returns the script's directory.
func t3Fakes(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "t3")
	if err := os.WriteFile(path, []byte(fmt.Sprintf(fakeT3Script, dir)), 0o700); err != nil {
		t.Fatal(err)
	}
	oldLook, oldEnv, oldTune := lookT3, t3Env, t3Tune
	lookT3 = func() (string, error) { return path, nil }
	t3Env = func() []string { return []string{"PATH=" + dir, "GH_RUN_TAP_SECRET=" + testkit.Secret} }
	t3Tune = func(c *t3adapter.Config) { c.Window = 20 * time.Millisecond }
	t.Cleanup(func() { lookT3, t3Env, t3Tune = oldLook, oldEnv, oldTune })
	return dir
}

func t3With(env map[string]string) cmdFunc {
	return func(ctx context.Context, args []string, stdout, stderr io.Writer, log *slog.Logger) int {
		return t3Cmd(ctx, args, func(k string) string { return env[k] }, stdout, stderr, log)
	}
}

func t3Args(path string, extra ...string) []string {
	return append([]string{"--repo", testkit.Repo, "--sha", testkit.SHA, "--socket", path}, extra...)
}

func readCall(t *testing.T, dir string, n int, ext string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("call-%d.%s", n, ext)))
	if err != nil {
		t.Fatal(err)
	}
	testkit.Record(b)
	return string(b)
}

// A7, A11: the thread comes from --thread over GH_RUN_TAP_T3_THREAD, the
// argv is fixed, and neither the child nor the output sees the secret or
// the fixture title.
func TestT3Send(t *testing.T) {
	dir := t3Fakes(t)
	path := sockPath(t)
	h, _ := testHub(t)
	serveHub(t, path, h)
	env := map[string]string{"GH_RUN_TAP_T3_THREAD": "thread-fake-from-env"}
	c := start(t, t3With(env), t3Args(path, "--thread", fakeThread)...)
	subsAre(t, h, 1)
	h.Ingest(fixture(t, "completed.payload.json", "g1", 0, nil))
	// The adapter logs "sent" after the child exits, so its files are
	// complete.
	eventually(t, "the send", func() bool { return strings.Contains(c.err.String(), "msg=sent") })
	c.cancel()
	if code := c.exit(t); code != exitSIGINT {
		t.Errorf("exit %d", code)
	}
	if got := readCall(t, dir, 1, "argv"); got != "thread\nshow\n"+fakeThread+"\n--json\n" {
		t.Errorf("preflight argv %q", got)
	}
	if got := readCall(t, dir, 2, "argv"); got != "thread\nsend\n"+fakeThread+"\n-\n" {
		t.Errorf("send argv %q", got)
	}
	childEnv := readCall(t, dir, 2, "env")
	if strings.Contains(childEnv, "GH_RUN_TAP_SECRET") {
		t.Error("the child environment holds GH_RUN_TAP_SECRET")
	}
	stdin := readCall(t, dir, 2, "stdin")
	if !strings.HasPrefix(stdin, "[gh-run-tap] octo-org/octo-repo sha ") || !strings.Contains(stdin, "completed/success") {
		t.Errorf("stdin %q", stdin)
	}
	clean(t, stdin+childEnv)
	if out := c.out.String(); out != "" {
		t.Errorf("stdout %q", out)
	}
	errText := c.err.String()
	clean(t, errText)
	if strings.Contains(errText, "thread-fake-from-env") || strings.Count(errText, fakeThread) != 1 {
		t.Errorf("stderr:\n%s", errText)
	}
}

// --dry-run prints to stdout, needs no t3, and takes the thread from the
// environment.
func TestT3DryRun(t *testing.T) {
	t3Fakes(t)
	lookT3 = func() (string, error) { t.Error("--dry-run looked up t3"); return "", errors.New("no") }
	path := sockPath(t)
	h, _ := testHub(t)
	serveHub(t, path, h)
	env := map[string]string{"GH_RUN_TAP_T3_THREAD": fakeThread}
	c := start(t, t3With(env), t3Args(path, "--dry-run", "--all-states")...)
	subsAre(t, h, 1)
	h.Ingest(fixture(t, "requested.payload.json", "g1", 0, nil))
	lines := c.lines(t, 3)
	if !strings.HasPrefix(lines[0], "[gh-run-tap] ") || !strings.Contains(lines[1], "requested") || lines[2] != "" {
		t.Errorf("stdout %q", lines)
	}
	clean(t, c.out.String()+c.err.String())
}

// A9: no thread exits 2, an unusable thread or flag exits 2, and no t3 on
// PATH exits 5. None of them subscribes.
func TestT3Refusals(t *testing.T) {
	t3Fakes(t)
	path := sockPath(t)
	h, _ := testHub(t)
	serveHub(t, path, h)
	none := t3With(nil)
	for _, c := range []struct {
		args []string
		want int
	}{
		{t3Args(path), exitUsage},
		{t3Args(path, "--thread", "-rf"), exitUsage},
		{t3Args(path, "--thread", "thread fake"), exitUsage},
		{t3Args(path, "--thread", fakeThread, "--max-messages", "0"), exitUsage},
		{t3Args(path, "--thread", fakeThread, "--max-messages", "201"), exitUsage},
		{t3Args(path, "--thread", fakeThread, "--ttl-minutes", "0"), exitUsage},
		{t3Args(path, "--thread", fakeThread, "--ttl-minutes", "10081"), exitUsage},
		{t3Args(path, "--thread", fakeThread, "--base-dir", "-x"), exitUsage},
		{[]string{"--thread", fakeThread, "--repo", testkit.Repo, "--socket", path}, exitUsage},
		{t3Args(path, "--thread", fakeThread, "extra"), exitUsage},
	} {
		code, _, errText := runNow(t, none, c.args...)
		if code != c.want {
			t.Errorf("%q: exit %d, want %d: %s", c.args, code, c.want, errText)
		}
	}
	lookT3 = func() (string, error) { return "", errors.New("not found") }
	if code, _, errText := runNow(t, none, t3Args(path, "--thread", fakeThread)...); code != exitStopped || !strings.Contains(errText, "t3 not found") {
		t.Errorf("no t3: exit %d: %s", code, errText)
	}
	if n := h.Status().Subscriptions; n != 0 {
		t.Errorf("%d subscriptions", n)
	}
}

// A9: the real PATH lookup finds nothing in an empty directory and exits
// 5. PATH holds only that directory, so no real t3 can run.
func TestT3NotOnPath(t *testing.T) {
	cmd, out := child(t, append([]string{"t3", "--thread", fakeThread}, t3Args(sockPath(t))...)...)
	empty := t.TempDir()
	for i, kv := range cmd.Env {
		if strings.HasPrefix(kv, "PATH=") {
			cmd.Env[i] = "PATH=" + empty
		}
	}
	code := exitCode(t, cmd.Run())
	testkit.Record(out.Bytes())
	if code != exitStopped {
		t.Errorf("exit %d: %s", code, out)
	}
}

// A9: a second adapter for the same thread and key exits 1; a daemon that
// is not running exits 3.
func TestT3LockAndUnreachable(t *testing.T) {
	t3Fakes(t)
	path := sockPath(t)
	if code, _, errText := runNow(t, t3With(nil), t3Args(path, "--thread", fakeThread)...); code != exitUnreachable {
		t.Errorf("no daemon: exit %d: %s", code, errText)
	}
	h, _ := testHub(t)
	serveHub(t, path, h)
	start(t, t3With(nil), t3Args(path, "--thread", fakeThread)...)
	subsAre(t, h, 1)
	code, _, errText := runNow(t, t3With(nil), t3Args(path, "--thread", fakeThread)...)
	if code != exitError || !strings.Contains(errText, "already forwarding") {
		t.Errorf("second adapter: exit %d: %s", code, errText)
	}
	if n := h.Status().Subscriptions; n != 1 {
		t.Errorf("%d subscriptions", n)
	}
}

// A10: SIGINT and SIGTERM end the adapter with 130 and 143 and drop its
// subscription.
func TestT3Signals(t *testing.T) {
	for _, c := range []struct {
		sig  syscall.Signal
		want int
	}{{syscall.SIGINT, exitSIGINT}, {syscall.SIGTERM, exitSIGTERM}} {
		path := sockPath(t)
		h, _ := testHub(t)
		serveHub(t, path, h)
		// Ingested before start, the run arrives as a replay with the
		// subscribe reply, so it is pending once "subscribed" is logged.
		h.Ingest(fixture(t, "completed.payload.json", "g1", 0, nil))
		cmd, _ := child(t, append([]string{"t3", "--thread", fakeThread, "--dry-run"}, t3Args(path)...)...)
		var stdout, errOut syncBuf
		cmd.Stdout, cmd.Stderr = &stdout, &errOut
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		eventually(t, "subscribed", func() bool { return strings.Contains(errOut.String(), "msg=subscribed") })
		cmd.Process.Signal(c.sig)
		code := exitCode(t, cmd.Wait())
		if code != c.want {
			t.Errorf("%v: exit %d, stderr %q", c.sig, code, errOut.String())
		}
		if !strings.Contains(errOut.String(), "unsent_runs=1") {
			t.Errorf("%v: stderr lacks the dropped count: %q", c.sig, errOut.String())
		}
		if stdout.String() != "" {
			t.Errorf("%v: stdout %q", c.sig, stdout.String())
		}
		subsAre(t, h, 0)
		clean(t, errOut.String())
	}
}
