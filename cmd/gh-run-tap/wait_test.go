package main

import (
	"encoding/json"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/tapclient"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

func waitArgs(path string, extra ...string) []string {
	return streamArgs(path, extra...)
}

var summaryRe = regexp.MustCompile(`^wait (matched|timeout|cancelled)( reason=(settled|completed|change|red))? runs=\d+ pending=\d+ red=\d+ replay=(true|false) gap=(true|false) cursor=\S+$`)

func cursorOf(t *testing.T, summary string) string {
	t.Helper()
	i := strings.Index(summary, " cursor=")
	if i < 0 {
		t.Fatalf("no cursor in %q", summary)
	}
	return summary[i+len(" cursor="):]
}

// A5 and A10 for the CLI: red exits 6 at once, green settles to 0, a
// follow-up with the cursor times out with 4, and a later settle on a
// green run after the red return still reports red and exits 6.
func TestWaitCLI(t *testing.T) {
	old := waitSettle
	waitSettle = 100 * time.Millisecond
	t.Cleanup(func() { waitSettle = old })

	path := sockPath(t)
	h, _ := testHub(t)
	serveHub(t, path, h)
	h.Ingest(fixture(t, "completed.payload.json", "g1", 0, nil))

	code, out, _ := runNow(t, waitCmd, waitArgs(path)...)
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	if code != exitOK || len(lines) != 2 || lines[0] != "run test completed/success (replay, 6m old) "+runURL {
		t.Fatalf("green: exit %d, stdout %q", code, out)
	}
	if !summaryRe.MatchString(lines[1]) || !strings.HasPrefix(lines[1], "wait matched reason=settled runs=1 pending=0 red=0 replay=true gap=false ") {
		t.Errorf("green summary %q", lines[1])
	}
	cur := cursorOf(t, lines[1])

	code, out, _ = runNow(t, waitCmd, waitArgs(path, "--after", cur, "--timeout", "1s")...)
	if code != exitTimeout || !strings.HasPrefix(out, "wait timeout runs=1 pending=0 red=0 ") {
		t.Errorf("covered: exit %d, stdout %q", code, out)
	}

	// A red run returns at once, then a green one settles with red still 1.
	h.Ingest(fixture(t, "completed.payload.json", "g2", 2, failure))
	code, out, _ = runNow(t, waitCmd, waitArgs(path, "--after", cur)...)
	lines = strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	if code != exitRed || len(lines) != 2 || !strings.HasPrefix(lines[1], "wait matched reason=red runs=2 pending=0 red=1 ") {
		t.Fatalf("red: exit %d, stdout %q", code, out)
	}
	h.Ingest(fixture(t, "completed.payload.json", "g3", 3, nil))
	code, out, _ = runNow(t, waitCmd, waitArgs(path, "--after", cursorOf(t, lines[1]))...)
	if code != exitRed || !strings.Contains(out, "wait matched reason=settled runs=3 pending=0 red=1 ") || !strings.Contains(out, "runs/3\n") {
		t.Errorf("settle after red: exit %d, stdout %q", code, out)
	}
}

// --json prints one WaitResult object.
func TestWaitCLIJSON(t *testing.T) {
	path := sockPath(t)
	h, _ := testHub(t)
	serveHub(t, path, h)
	h.Ingest(fixture(t, "completed.payload.json", "g1", 0, failure))
	code, out, _ := runNow(t, waitCmd, waitArgs(path, "--json", "--until", "completed")...)
	if code != exitRed || strings.Count(out, "\n") != 1 {
		t.Fatalf("exit %d, stdout %q", code, out)
	}
	var r tapclient.WaitResult
	if err := json.Unmarshal([]byte(out), &r); err != nil {
		t.Fatal(err)
	}
	if r.Outcome != "matched" || r.Reason != "completed" || r.Red != 1 || len(r.Runs) != 1 || !r.Replay || r.Daemon != "connected" {
		t.Errorf("result %+v", r)
	}
	if strings.Contains(out, `"title"`) {
		t.Error("result carries title")
	}
}

// A5: zero runs gives timeout with empty runs and exit 4; the daemon gone
// at the timeout gives exit 3.
func TestWaitCLITimeouts(t *testing.T) {
	path := sockPath(t)
	h, _ := testHub(t)
	s := serveHub(t, path, h)
	code, out, _ := runNow(t, waitCmd, waitArgs(path, "--timeout", "1s", "--json")...)
	var r tapclient.WaitResult
	if err := json.Unmarshal([]byte(out), &r); err != nil {
		t.Fatalf("stdout %q: %v", out, err)
	}
	if code != exitTimeout || r.Outcome != "timeout" || r.Runs == nil || len(r.Runs) != 0 {
		t.Errorf("zero runs: exit %d, result %+v", code, r)
	}

	c := start(t, waitCmd, waitArgs(path, "--timeout", "1s")...)
	subsAre(t, h, 1)
	s.Close()
	if code := c.exit(t); code != exitUnreachable {
		t.Errorf("daemon gone: exit %d, stdout %q", code, c.out)
	}
}

// A10: wait's usage and unreachable exit codes.
func TestWaitCLIExitCodes(t *testing.T) {
	missing := sockPath(t)
	for _, c := range []struct {
		name string
		args []string
	}{
		{"no key", []string{"--repo", testkit.Repo, "--socket", missing}},
		{"bad until", waitArgs(missing, "--until", "green")},
		{"timeout too short", waitArgs(missing, "--timeout", "500ms")},
		{"timeout zero", waitArgs(missing, "--timeout", "0s")},
		{"timeout too long", waitArgs(missing, "--timeout", "2h")},
		{"bad cursor", waitArgs(missing, "--after", "v1.!!!")},
		{"bad duration", waitArgs(missing, "--timeout", "soon")},
	} {
		if code, _, _ := runNow(t, waitCmd, c.args...); code != exitUsage {
			t.Errorf("%s: exit %d", c.name, code)
		}
	}
	if code, _, errText := runNow(t, waitCmd, waitArgs(missing)...); code != exitUnreachable || !strings.Contains(errText, "gh-run-tap setup") {
		t.Errorf("unreachable: exit %d, stderr %q", code, errText)
	}
	refused := sockPath(t)
	refusingDaemon(t, refused, true)
	if code, _, _ := runNow(t, waitCmd, waitArgs(refused)...); code != exitError {
		t.Errorf("refused: exit %d", code)
	}
}

// A10: a signal prints the cancelled result first, then exits 130 or 143,
// and the subscription is gone.
func TestWaitCLISignals(t *testing.T) {
	for _, c := range []struct {
		sig  syscall.Signal
		want int
	}{{syscall.SIGINT, exitSIGINT}, {syscall.SIGTERM, exitSIGTERM}} {
		path := sockPath(t)
		h, _ := testHub(t)
		serveHub(t, path, h)
		cmd, errOut := child(t, append([]string{"wait"}, waitArgs(path, "--timeout", "30s")...)...)
		var stdout syncBuf
		cmd.Stdout = &stdout
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		subsAre(t, h, 1)
		cmd.Process.Signal(c.sig)
		code := exitCode(t, cmd.Wait())
		testkit.Record(errOut.Bytes())
		if code != c.want || !strings.HasPrefix(stdout.String(), "wait cancelled runs=0 ") {
			t.Errorf("%v: exit %d, stdout %q, stderr %q", c.sig, code, stdout.String(), errOut)
		}
		subsAre(t, h, 0)
	}
}
