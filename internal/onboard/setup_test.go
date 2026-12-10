package onboard

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/secret"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

var bothOS = []string{"darwin", "linux"}

func (h *harness) callNames() []string {
	var out []string
	for _, c := range h.sys.calls() {
		out = append(out, c.String())
	}
	return out
}

func (h *harness) mutatingCalls() []string {
	var out []string
	for _, c := range h.sys.calls() {
		if mutating(c.cmd) {
			out = append(out, c.String())
		}
	}
	return out
}

func (h *harness) indexOf(prefix string) int {
	for i, c := range h.callNames() {
		if strings.HasPrefix(c, prefix) {
			return i
		}
	}
	return -1
}

func mode(t *testing.T, p string) os.FileMode {
	t.Helper()
	fi, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Mode().Perm()
}

// B2, B7: a fresh non-interactive run generates the secret in the default
// store, installs and starts the unit, and runs doctor. No other program
// runs (the fake fails on gh or tailscale).
func TestSetupFresh(t *testing.T) {
	for _, goos := range bothOS {
		t.Run(goos, func(t *testing.T) {
			h := newHarness(t, goos)
			if code := h.setup("--non-interactive"); code != ExitOK {
				t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, h.stdout, h.stderr)
			}
			st := h.state()
			if goos == "darwin" {
				if !h.sys.kcPresent || h.sys.kcValue != generated {
					t.Errorf("Keychain holds %v %q", h.sys.kcPresent, h.sys.kcValue)
				}
				if st.SecretStore != StoreKeychain {
					t.Errorf("secret_store = %q", st.SecretStore)
				}
				if h.indexOf("launchctl bootstrap") < 0 {
					t.Errorf("no bootstrap: %v", h.callNames())
				}
			} else {
				got, err := secret.File{Path: h.secretPath(), UID: h.env.UID}.Lookup()
				if err != nil || got != generated {
					t.Errorf("secret file = %q, %v", got, err)
				}
				if m := mode(t, h.secretPath()); m != 0o600 {
					t.Errorf("secret file mode %o", m)
				}
				if m := mode(t, filepath.Dir(h.secretPath())); m != 0o700 {
					t.Errorf("secret dir mode %o", m)
				}
				if len(generated) != 64 {
					t.Errorf("generated %d characters", len(generated))
				}
				want := []string{"systemctl --user daemon-reload", "systemctl --user enable --now gh-run-tap.service"}
				if got := h.mutatingCalls(); !reflect.DeepEqual(got, want) {
					t.Errorf("mutating calls = %q, want %q", got, want)
				}
				if !strings.Contains(h.stdout.String(), "loginctl enable-linger") {
					t.Errorf("no linger hint:\n%s", h.stdout)
				}
				if st.SecretStore != StoreFile {
					t.Errorf("secret_store = %q", st.SecretStore)
				}
			}
			if !st.SecretCreated {
				t.Error("secret_created is false")
			}
			if st.Service == nil || st.Service.Binary != h.bin || st.Service.Port != DefaultPort || st.Service.UnitPath != h.unitPath() {
				t.Errorf("service state = %+v", st.Service)
			}
			if m := mode(t, h.unitPath()); m != 0o644 {
				t.Errorf("unit mode %o", m)
			}
			if m := mode(t, filepath.Join(h.home, ".gh-run-tap", "setup.json")); m != 0o600 {
				t.Errorf("state mode %o", m)
			}
			for _, id := range []string{"D1", "D2", "D3", "D4", "D5", "D6", "D7"} {
				if !strings.Contains(h.stdout.String(), " "+id+" ") {
					t.Errorf("doctor output lacks %s:\n%s", id, h.stdout)
				}
			}
		})
	}
}

// B2: an existing secret is never replaced; the fake records no write.
func TestSetupKeepsExistingSecret(t *testing.T) {
	t.Run("file", func(t *testing.T) {
		h := newHarness(t, "linux")
		h.writeSecretFile(testkit.Secret)
		before, _ := os.ReadFile(h.secretPath())
		if code := h.setup("--non-interactive"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.stderr)
		}
		after, _ := os.ReadFile(h.secretPath())
		if !bytes.Equal(before, after) {
			t.Error("the secret file changed")
		}
		if h.state().SecretCreated {
			t.Error("secret_created set for a secret setup did not create")
		}
	})
	t.Run("keychain", func(t *testing.T) {
		h := newHarness(t, "darwin")
		h.sys.kcPresent, h.sys.kcValue = true, testkit.Secret
		if code := h.setup("--non-interactive"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.stderr)
		}
		for _, c := range h.mutatingCalls() {
			if strings.HasPrefix(c, "security") {
				t.Errorf("wrote the Keychain: %s", c)
			}
		}
		if _, err := os.Stat(h.secretPath()); err == nil {
			t.Error("created a secret file next to the Keychain item")
		}
	})
	t.Run("short", func(t *testing.T) {
		h := newHarness(t, "linux")
		h.writeSecretFile("short")
		if code := h.setup("--non-interactive"); code != ExitFailed {
			t.Fatalf("exit %d", code)
		}
		if b, _ := os.ReadFile(h.secretPath()); string(b) != "short\n" {
			t.Errorf("short secret replaced with %q", b)
		}
	})
}

// A secret only in GH_RUN_TAP_SECRET does not count: the service never
// sees this shell's environment. setup stops without generating one.
func TestSetupEnvOnlySecret(t *testing.T) {
	h := newHarness(t, "linux")
	h.env.Getenv = func(k string) string {
		if k == secret.EnvVar {
			return testkit.Secret
		}
		return ""
	}
	if code := h.setup("--non-interactive"); code != ExitFailed {
		t.Fatalf("exit %d", code)
	}
	if !strings.Contains(h.stderr.String(), secret.EnvVar+" is set") {
		t.Errorf("stderr:\n%s", h.stderr)
	}
	if _, err := os.Stat(h.secretPath()); err == nil {
		t.Error("a secret file was written")
	}
	if got := h.mutatingCalls(); len(got) > 0 {
		t.Errorf("mutating calls: %q", got)
	}
}

// A failed Keychain read-back removes the item this run wrote.
func TestSetupKeychainReadBackFails(t *testing.T) {
	h := newHarness(t, "darwin")
	h.sys.onRun = func(c sysexec.Cmd) {
		if len(c.Args) == 1 && c.Args[0] == "-i" {
			h.sys.mu.Lock()
			h.sys.kcValue = "something-else-entirely-0123456789abcdef"
			h.sys.mu.Unlock()
		}
	}
	if code := h.setup("--non-interactive"); code != ExitFailed {
		t.Fatalf("exit %d", code)
	}
	if h.sys.kcPresent {
		t.Error("the unverified Keychain item was left")
	}
	if h.indexOf("security delete-generic-password") < 0 {
		t.Errorf("no delete: %v", h.callNames())
	}
	if h.indexOf("launchctl bootstrap") >= 0 {
		t.Error("the service step ran after S2 failed")
	}
}

// B6: a second identical run records no mutating call and leaves every
// file's bytes and mtime unchanged.
func TestSetupIdempotent(t *testing.T) {
	for _, goos := range bothOS {
		t.Run(goos, func(t *testing.T) {
			h := newHarness(t, goos)
			args := []string{"--non-interactive", "--skill", "--skill-dir", filepath.Join(h.home, "agent", "skills")}
			if code := h.setup(args...); code != ExitOK {
				t.Fatalf("first run: exit %d\n%s", code, h.stderr)
			}
			if !exists(filepath.Join(h.home, "agent", "skills", "gh-run-tap", "SKILL.md")) {
				t.Fatal("first run did not write the skill")
			}
			snap := h.snapshot()
			h.sys.reset()
			if code := h.setup(args...); code != ExitOK {
				t.Fatalf("second run: exit %d\n%s", code, h.stderr)
			}
			if got := h.mutatingCalls(); len(got) > 0 {
				t.Errorf("second run made mutating calls: %q", got)
			}
			after := h.snapshot()
			// setup.lock is opened for the flock but never written.
			if !reflect.DeepEqual(snap, after) {
				for p, v := range after {
					if snap[p] != v {
						t.Errorf("%s changed", p)
					}
				}
			}
		})
	}
}

// B5: --dry-run on a fresh and on a configured home leaves the tree
// byte-identical and runs only the read-only probes of section 4.1.
func TestSetupDryRun(t *testing.T) {
	for _, goos := range bothOS {
		for _, configured := range []bool{false, true} {
			name := goos + "/fresh"
			if configured {
				name = goos + "/configured"
			}
			t.Run(name, func(t *testing.T) {
				h := newHarness(t, goos)
				if configured {
					if code := h.setup("--non-interactive"); code != ExitOK {
						t.Fatalf("setup: exit %d\n%s", code, h.stderr)
					}
					// Change the rendered unit so the plan has work to show.
					h.sys.reset()
				}
				snap := h.snapshot()
				h.stdout.Reset()
				args := []string{"--dry-run", "--skill", "--skill-dir", filepath.Join(h.home, "agent", "skills")}
				if configured {
					args = append(args, "--port", "18471")
				}
				if code := h.setup(args...); code != ExitOK {
					t.Fatalf("dry run: exit %d\n%s", code, h.stderr)
				}
				if !reflect.DeepEqual(snap, h.snapshot()) {
					t.Error("the home tree changed")
				}
				for _, c := range h.sys.calls() {
					if !readOnly(c.cmd) {
						t.Errorf("call not on the read-only list: %s", c)
					}
				}
				out := h.stdout.String()
				if strings.Count(out, "skill: would write") != 2 {
					t.Errorf("plan lacks the two skill files:\n%s", out)
				}
				if !strings.Contains(out, "would run: gh-run-tap doctor") {
					t.Errorf("plan lacks the doctor line:\n%s", out)
				}
				if !configured {
					if goos == "darwin" && !strings.Contains(out, "-w <redacted>") {
						t.Errorf("plan does not redact the Keychain stdin:\n%s", out)
					}
					if goos == "linux" && !strings.Contains(out, "<redacted>") {
						t.Errorf("plan does not redact the file content:\n%s", out)
					}
				}
				if !strings.Contains(out, "--port") || !strings.Contains(out, "would") {
					t.Errorf("plan lacks the unit content:\n%s", out)
				}
			})
		}
	}
}

// B7: a piped stdin without --non-interactive is a usage error, and the
// flags of later steps parse but are refused.
func TestSetupUsage(t *testing.T) {
	h := newHarness(t, "linux")
	if code := h.setup(); code != ExitUsage {
		t.Errorf("piped stdin: exit %d", code)
	}
	refused := map[string]bool{"--start-tunnel": true}
	many := []string{}
	for i := 0; i < MaxTargets+1; i++ {
		many = append(many, "--repo", fmt.Sprintf("o/r%d", i))
	}
	for _, args := range [][]string{
		{"--start-tunnel", "tailscale"},
		{"--skill-dir", "rel/skills"},
		{"--secret-store", "vault"},
		{"--port", "0"},
		{"--socket", "rel/tap.sock"},
		{"extra"},
		{"--public-url", "http://x.ts.net/webhook"},
		{"--public-url", "https://127.0.0.1/webhook"},
		{"--repo", "nobody"},
		{"--repo", "../x"},
		{"--org", "a/b"},
		{"--org", "a", "--org", "b"},
		many,
		// Targets without a URL, and a trial URL without
		// --allow-trial-url, fail before any step under --non-interactive.
		{"--repo", "a/b"},
		{"--public-url", "https://smee.io/abc", "--repo", "a/b"},
		{"--public-url", "https://x.trycloudflare.com/webhook", "--org", "a"},
	} {
		h.stderr.Reset()
		code := h.setup(append([]string{"--non-interactive"}, args...)...)
		if code != ExitUsage {
			t.Errorf("%q: exit %d", args, code)
		}
		if got := strings.Contains(h.stderr.String(), "not available in this build"); got != refused[args[0]] {
			t.Errorf("%q: stderr %q", args, h.stderr)
		}
	}
	h2 := newHarness(t, "linux")
	if code := h2.setup("--non-interactive", "--secret-store", "keychain"); code != ExitUsage {
		t.Errorf("keychain on Linux: exit %d", code)
	}
	if got := len(h.sys.calls()) + len(h2.sys.calls()); got != 0 {
		t.Errorf("usage errors ran %d commands", got)
	}
}

// B9: when the socket never answers, the new unit is unloaded and the
// previous file's bytes are restored.
func TestSetupServiceFailureRollsBack(t *testing.T) {
	for _, goos := range bothOS {
		t.Run(goos+"/replace", func(t *testing.T) {
			h := newHarness(t, goos)
			h.writeSecretFile(testkit.Secret)
			old := []byte("previous unit, not ours\n")
			if err := os.MkdirAll(filepath.Dir(h.unitPath()), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(h.unitPath(), old, 0o644); err != nil {
				t.Fatal(err)
			}
			logLines := ""
			for i := 0; i < 30; i++ {
				logLines += "log line " + string(rune('A'+i%26)) + "\n"
			}
			if err := os.WriteFile(filepath.Join(h.home, ".gh-run-tap", "serve.log"), []byte(logLines), 0o600); err != nil {
				t.Fatal(err)
			}
			h.sys.loaded = true
			h.sys.broken = true
			if code := h.setup("--non-interactive"); code != ExitFailed {
				t.Fatalf("exit %d", code)
			}
			got, _ := os.ReadFile(h.unitPath())
			if !bytes.Equal(got, old) {
				t.Errorf("unit file = %q, want the previous bytes", got)
			}
			start, stop := "launchctl bootstrap", "launchctl bootout"
			if goos == "linux" {
				start, stop = "systemctl --user enable --now", "systemctl --user disable --now"
			}
			names := h.callNames()
			first := h.indexOf(start)
			unloaded := false
			for _, c := range names[first+1:] {
				if strings.HasPrefix(c, stop) {
					unloaded = true
				}
			}
			if first < 0 || !unloaded {
				t.Errorf("the new unit was not unloaded after start: %q", names)
			}
			// The previous unit was running, so it is started again from
			// its restored file after the new one is unloaded.
			lastStop, lastStart := -1, -1
			for i, c := range names {
				if strings.HasPrefix(c, stop) {
					lastStop = i
				}
				if strings.HasPrefix(c, start) {
					lastStart = i
				}
			}
			if lastStart < lastStop || lastStart == first || !h.sys.loaded {
				t.Errorf("the previous unit was not started again: loaded %v, calls %q", h.sys.loaded, names)
			}
			if n := strings.Count(h.stderr.String(), "  log line "); n != LogTailLines {
				t.Errorf("printed %d log lines, want %d:\n%s", n, LogTailLines, h.stderr)
			}
			if h.state().Service != nil {
				t.Error("a failed service was recorded")
			}
		})
		t.Run(goos+"/fresh", func(t *testing.T) {
			h := newHarness(t, goos)
			h.writeSecretFile(testkit.Secret)
			h.sys.broken = true
			if code := h.setup("--non-interactive"); code != ExitFailed {
				t.Fatalf("exit %d", code)
			}
			if _, err := os.Stat(h.unitPath()); !os.IsNotExist(err) {
				t.Errorf("the new unit file was left: %v", err)
			}
			if h.sys.loaded {
				t.Error("the new unit is still loaded")
			}
		})
	}
}

// A failing bootstrap rolls back too.
func TestSetupStartFails(t *testing.T) {
	h := newHarness(t, "darwin")
	h.writeSecretFile(testkit.Secret)
	h.sys.failBootstrap = true
	if code := h.setup("--non-interactive"); code != ExitFailed {
		t.Fatalf("exit %d", code)
	}
	if _, err := os.Stat(h.unitPath()); !os.IsNotExist(err) {
		t.Errorf("unit file left: %v", err)
	}
}

func TestSetupNoUserManager(t *testing.T) {
	h := newHarness(t, "linux")
	h.sys.noUserManager = true
	if code := h.setup("--non-interactive"); code != ExitFailed {
		t.Fatalf("exit %d", code)
	}
	if !strings.Contains(h.stderr.String(), "--no-service") {
		t.Errorf("stderr does not name --no-service:\n%s", h.stderr)
	}
	if _, err := os.Stat(h.unitPath()); !os.IsNotExist(err) {
		t.Error("a unit file was written")
	}
}

// --no-service is recorded, so S9's doctor warns on D5 instead of
// failing. D6 still fails while no daemon answers, with a fix that says
// to start one; once one answers, setup exits 0.
func TestSetupNoService(t *testing.T) {
	h := newHarness(t, "linux")
	if code := h.setup("--non-interactive", "--no-service"); code != ExitFailed {
		t.Fatalf("no daemon: exit %d", code)
	}
	for _, c := range h.callNames() {
		if strings.Contains(c, "enable") || strings.Contains(c, "daemon-reload") {
			t.Errorf("service call with --no-service: %s", c)
		}
	}
	if st := h.state(); st.Service != nil || !st.ServiceSkipped {
		t.Errorf("state = %+v", st)
	}
	if _, err := os.Stat(h.secretPath()); err != nil {
		t.Errorf("secret step did not run: %v", err)
	}
	out := h.stdout.String()
	if !strings.Contains(out, "warn D5 service: skipped (--no-service)") || !strings.Contains(out, "start gh-run-tap serve yourself") {
		t.Errorf("doctor output:\n%s", out)
	}

	// A daemon started by hand answers.
	h.env.Probe = func(context.Context, string) (*hub.Status, error) {
		return &hub.Status{StartedAt: h.now, Rejections: map[string]uint64{}}, nil
	}
	h.stdout.Reset()
	if code := h.setup("--non-interactive", "--no-service"); code != ExitOK {
		t.Fatalf("daemon answering: exit %d\n%s\n%s", code, h.stdout, h.stderr)
	}

	// A later run that installs the service clears the skip.
	h.env.Probe = h.probe
	if code := h.setup("--non-interactive"); code != ExitOK {
		t.Fatalf("with the service: exit %d\n%s", code, h.stderr)
	}
	if st := h.state(); st.Service == nil || st.ServiceSkipped {
		t.Errorf("state after installing = %+v", st)
	}
}

// A unit that fails to start is not a missing user manager: the error
// does not suggest --no-service.
func TestSetupStartFailsNoBusHint(t *testing.T) {
	h := newHarness(t, "linux")
	h.writeSecretFile(testkit.Secret)
	h.sys.failBootstrap = true
	if code := h.setup("--non-interactive"); code != ExitFailed {
		t.Fatalf("exit %d", code)
	}
	if strings.Contains(h.stderr.String(), "--no-service") {
		t.Errorf("stderr suggests --no-service for a failed start:\n%s", h.stderr)
	}
	if !strings.Contains(h.stderr.String(), "Job failed") {
		t.Errorf("stderr does not carry systemctl's message:\n%s", h.stderr)
	}
}

// Readiness gives up after ReadyTimeout in all, however long each probe
// takes, not after 40 probes of up to ProbeTimeout each.
func TestSetupReadinessBounded(t *testing.T) {
	h := newHarness(t, "linux")
	h.writeSecretFile(testkit.Secret)
	probes := 0
	h.env.Probe = func(context.Context, string) (*hub.Status, error) {
		probes++
		h.now = h.now.Add(ProbeTimeout)
		return nil, errors.New("timeout")
	}
	start := h.now
	if code := h.setup("--non-interactive"); code != ExitFailed {
		t.Fatalf("exit %d", code)
	}
	// S9's doctor probes once more after the rollback.
	if probes > 7 {
		t.Errorf("%d probes", probes)
	}
	if took := h.now.Sub(start); took > ReadyTimeout+2*ProbeTimeout {
		t.Errorf("readiness took %v", took)
	}
}

// The launchd stop poll is bounded the same way, and so is the wait for
// the job to go before the previous unit starts again: two ReadyTimeout
// windows in all.
func TestSetupStopPollBounded(t *testing.T) {
	h := configured(t, "darwin")
	os.WriteFile(h.unitPath(), []byte("hand-edited\n"), 0o644)
	prints := 0
	h.sys.onRun = func(c sysexec.Cmd) {
		switch c.Args[0] {
		case "bootout":
			// launchd keeps listing the job.
			h.sys.mu.Lock()
			h.sys.loaded = true
			h.sys.mu.Unlock()
		case "print":
			prints++
			h.now = h.now.Add(ProbeTimeout)
		}
	}
	start := h.now
	if code := h.setup("--non-interactive"); code != ExitFailed {
		t.Fatalf("exit %d", code)
	}
	if !strings.Contains(h.stderr.String(), "still lists") {
		t.Errorf("stderr:\n%s", h.stderr)
	}
	if took := h.now.Sub(start); took > 2*ReadyTimeout+3*ProbeTimeout {
		t.Errorf("stop poll took %v over %d prints", took, prints)
	}
	// The job never went away, so nothing tried to bootstrap over it.
	if h.indexOf("launchctl bootstrap") >= 0 {
		t.Errorf("bootstrap while the job was listed: %q", h.callNames())
	}
}

// A stop that fails before anything is written starts the previous unit
// again when the stop took it down.
func TestSetupFailedStopRestarts(t *testing.T) {
	for _, goos := range bothOS {
		t.Run(goos, func(t *testing.T) {
			h := configured(t, goos)
			os.WriteFile(h.unitPath(), []byte("hand-edited\n"), 0o644)
			h.sys.failStop = true
			if code := h.setup("--non-interactive"); code != ExitFailed {
				t.Fatalf("exit %d", code)
			}
			if !strings.Contains(h.stderr.String(), "stopping the running daemon") {
				t.Errorf("stderr:\n%s", h.stderr)
			}
			if !h.sys.loaded {
				t.Errorf("the previous unit was left stopped: %q", h.callNames())
			}
			if b, _ := os.ReadFile(h.unitPath()); string(b) != "hand-edited\n" {
				t.Errorf("unit file = %q", b)
			}
		})
	}
}

// launchd can finish a bootout after stop gave up waiting for it. Setup
// still fails, but it bootstraps the previous unit once launchd lets go
// of the job instead of leaving the daemon stopped.
func TestSetupSlowBootoutRestarts(t *testing.T) {
	h := configured(t, "darwin")
	os.WriteFile(h.unitPath(), []byte("hand-edited\n"), 0o644)
	h.sys.bootoutLag = ReadyTimeout + 2*ReadyPoll
	if code := h.setup("--non-interactive"); code != ExitFailed {
		t.Fatalf("exit %d", code)
	}
	if !strings.Contains(h.stderr.String(), "stopping the running daemon") {
		t.Errorf("stderr:\n%s", h.stderr)
	}
	// After the bootout: a print that no longer finds the job, then a
	// bootstrap that succeeds.
	calls := h.sys.calls()
	bootout := h.indexOf("launchctl bootout")
	gone, restarted := -1, -1
	for i := bootout + 1; bootout >= 0 && i < len(calls); i++ {
		c := calls[i]
		switch c.cmd.Args[0] {
		case "print":
			if gone < 0 && c.res.ExitCode != 0 {
				gone = i
			}
		case "bootstrap":
			if gone >= 0 && c.res.ExitCode == 0 {
				restarted = i
			}
		}
	}
	if bootout < 0 || gone < 0 || restarted < 0 {
		t.Errorf("no bootstrap after launchd let go of the job: %q", h.callNames())
	}
	h.now = h.now.Add(h.sys.bootoutLag)
	if !h.sys.loaded {
		t.Errorf("the previous unit was left stopped: %q", h.callNames())
	}
	if b, _ := os.ReadFile(h.unitPath()); string(b) != "hand-edited\n" {
		t.Errorf("unit file = %q", b)
	}
}

func TestDefaultTempDirs(t *testing.T) {
	got := DefaultTempDirs()
	for _, want := range []string{os.TempDir(), "/tmp", "/var/tmp"} {
		if !slices.Contains(got, want) {
			t.Errorf("DefaultTempDirs() = %q, missing %s", got, want)
		}
	}
}

// S1 refuses a binary under the temporary directory, also when the
// temporary directory is reached through a symlink.
func TestSetupRefusesTempBinary(t *testing.T) {
	h := newHarness(t, "darwin")
	tmpBin := filepath.Join(h.tmp, "go-build1", "exe", "gh-run-tap")
	os.MkdirAll(filepath.Dir(tmpBin), 0o755)
	os.WriteFile(tmpBin, []byte("x"), 0o755)
	h.env.Executable = func() (string, error) { return tmpBin, nil }
	h.env.LookPath = func(string) (string, error) { return "", os.ErrNotExist }
	if code := h.setup("--non-interactive"); code != ExitFailed {
		t.Fatalf("exit %d", code)
	}
	if !strings.Contains(h.stderr.String(), "temporary directory") {
		t.Errorf("stderr:\n%s", h.stderr)
	}
	if len(h.sys.calls()) != 0 {
		t.Errorf("calls: %v", h.callNames())
	}

	link := filepath.Join(t.TempDir(), "tmplink")
	if err := os.Symlink(h.tmp, link); err != nil {
		t.Fatal(err)
	}
	h.env.TempDirs = []string{link}
	if code := h.setup("--non-interactive"); code != ExitFailed {
		t.Fatalf("through a symlink: exit %d", code)
	}

	// Every listed directory counts, not only the first.
	h.env.TempDirs = []string{filepath.Join(t.TempDir(), "elsewhere"), h.tmp}
	if code := h.setup("--non-interactive"); code != ExitFailed {
		t.Fatalf("second temp dir: exit %d", code)
	}
}

// The PATH entry wins when it is the same file as the executable.
func TestResolveBinaryPrefersPath(t *testing.T) {
	h := newHarness(t, "darwin")
	link := filepath.Join(filepath.Dir(h.bin), "..", "link-gh-run-tap")
	if err := os.Symlink(h.bin, link); err != nil {
		t.Fatal(err)
	}
	h.env.LookPath = func(string) (string, error) { return link, nil }
	got, err := resolveBinary(h.env)
	if err != nil {
		t.Fatal(err)
	}
	if want, _ := filepath.Abs(link); got != want {
		t.Errorf("binary = %s, want the PATH entry %s", got, want)
	}
	other := filepath.Join(filepath.Dir(h.bin), "other")
	os.WriteFile(other, []byte("y"), 0o755)
	h.env.LookPath = func(string) (string, error) { return other, nil }
	if got, _ := resolveBinary(h.env); got != h.bin {
		t.Errorf("binary = %s, want the executable", got)
	}
}

func TestSetupLockHeld(t *testing.T) {
	h := newHarness(t, "linux")
	unlock, err := takeLock(filepath.Join(h.home, ".gh-run-tap", "setup.lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	if code := h.setup("--non-interactive"); code != ExitFailed {
		t.Fatalf("exit %d", code)
	}
	if !strings.Contains(h.stderr.String(), "another gh-run-tap setup") {
		t.Errorf("stderr:\n%s", h.stderr)
	}
}

// --secret-store file with the secret in the Keychain copies it, restarts
// the service and deletes the item setup created.
func TestSetupMoveSecretToFile(t *testing.T) {
	h := newHarness(t, "darwin")
	if code := h.setup("--non-interactive"); code != ExitOK {
		t.Fatalf("setup: exit %d\n%s", code, h.stderr)
	}
	h.sys.reset()
	if code := h.setup("--non-interactive", "--secret-store", "file"); code != ExitOK {
		t.Fatalf("move: exit %d\n%s\n%s", code, h.stdout, h.stderr)
	}
	got, err := secret.File{Path: h.secretPath(), UID: h.env.UID}.Lookup()
	if err != nil || got != generated {
		t.Errorf("file = %q, %v", got, err)
	}
	if h.sys.kcPresent {
		t.Error("the Keychain item setup created was left")
	}
	if h.indexOf("launchctl bootout") < 0 || h.indexOf("launchctl bootstrap") < 0 {
		t.Errorf("service not restarted: %v", h.callNames())
	}
	if st := h.state(); st.SecretStore != StoreFile {
		t.Errorf("secret_store = %q", st.SecretStore)
	}
}

// The S2 prompt already asks to restart the daemon, so S4 does not ask
// again.
func TestSetupMoveSecretAsksOnce(t *testing.T) {
	h := newHarness(t, "darwin")
	if code := h.setup("--non-interactive", "--skill"); code != ExitOK {
		t.Fatalf("setup: exit %d\n%s", code, h.stderr)
	}
	h.sys.reset()
	h.stderr.Reset()
	h.interactive("y")
	if code := h.setup("--secret-store", "file"); code != ExitOK {
		t.Fatalf("move: exit %d\n%s\n%s", code, h.stdout, h.stderr)
	}
	if n := strings.Count(h.stderr.String(), "[y/N]") + strings.Count(h.stderr.String(), "[Y/n]"); n != 1 {
		t.Errorf("asked %d questions:\n%s", n, h.stderr)
	}
	if h.indexOf("launchctl bootout") < 0 || h.indexOf("launchctl bootstrap") < 0 {
		t.Errorf("service not restarted: %v", h.callNames())
	}
}

// A failed write of the secret file removes what it wrote, and the
// Keychain item stays.
func TestSetupMoveSecretPartialWrite(t *testing.T) {
	h := newHarness(t, "darwin")
	if code := h.setup("--non-interactive"); code != ExitOK {
		t.Fatalf("setup: exit %d\n%s", code, h.stderr)
	}
	orig := writeSecretFile
	t.Cleanup(func() { writeSecretFile = orig })
	writeSecretFile = func(f secret.File, value string) error {
		if err := os.WriteFile(f.Path, []byte(value[:4]), 0o600); err != nil {
			return err
		}
		return errors.New("no space left on device")
	}
	if code := h.setup("--non-interactive", "--secret-store", "file"); code != ExitFailed {
		t.Fatalf("exit %d", code)
	}
	if exists(h.secretPath()) {
		t.Error("a partial secret file was left")
	}
	if !h.sys.kcPresent {
		t.Error("the Keychain item was deleted after a failed copy")
	}
}

// An item setup did not create stays under --non-interactive.
func TestSetupMoveSecretKeepsForeignItem(t *testing.T) {
	h := newHarness(t, "darwin")
	h.sys.kcPresent, h.sys.kcValue = true, testkit.Secret
	if code := h.setup("--non-interactive", "--secret-store", "file"); code != ExitOK {
		t.Fatalf("exit %d\n%s", code, h.stderr)
	}
	if !h.sys.kcPresent {
		t.Error("deleted a Keychain item setup did not create")
	}
	if !strings.Contains(h.stdout.String(), "Keychain item is left") {
		t.Errorf("not reported:\n%s", h.stdout)
	}
}

func TestSetupInteractive(t *testing.T) {
	t.Run("yes", func(t *testing.T) {
		h := newHarness(t, "linux")
		h.interactive("y", "", "y")
		if code := h.setup(); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.stderr)
		}
		if !h.sys.loaded {
			t.Error("service not started")
		}
	})
	t.Run("defaults", func(t *testing.T) {
		// Empty answers take the defaults: Yes for the secret and a new
		// service.
		h := newHarness(t, "linux")
		h.interactive("", "", "")
		if code := h.setup(); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.stderr)
		}
	})
	t.Run("decline service", func(t *testing.T) {
		h := newHarness(t, "linux")
		h.interactive("y", "", "n")
		h.setup()
		if _, err := os.Stat(h.unitPath()); err == nil {
			t.Error("unit written after No")
		}
	})
	t.Run("replace defaults to no", func(t *testing.T) {
		h := newHarness(t, "linux")
		h.writeSecretFile(testkit.Secret)
		os.MkdirAll(filepath.Dir(h.unitPath()), 0o755)
		os.WriteFile(h.unitPath(), []byte("hand-edited\n"), 0o644)
		h.interactive("")
		h.setup()
		if b, _ := os.ReadFile(h.unitPath()); string(b) != "hand-edited\n" {
			t.Errorf("a changed unit was replaced on an empty answer: %q", b)
		}
	})
	t.Run("eof is no", func(t *testing.T) {
		h := newHarness(t, "linux")
		h.env.StdinTTY = true
		h.setup()
		if _, err := os.Stat(h.secretPath()); err == nil {
			t.Error("secret written on EOF")
		}
	})
}

// A signal during the service step rolls it back and exits 143 or 130.
func TestSetupSignal(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
		want  int
	}{{"SIGTERM", ErrSIGTERM, ExitSIGTERM}, {"SIGINT", nil, ExitSIGINT}} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, "darwin")
			h.writeSecretFile(testkit.Secret)
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			h.sys.onRun = func(c sysexec.Cmd) {
				if len(c.Args) > 0 && c.Args[0] == "bootstrap" {
					cancel(tc.cause)
				}
			}
			if code := Setup(ctx, h.env, []string{"--non-interactive"}); code != tc.want {
				t.Fatalf("exit %d, want %d\n%s", code, tc.want, h.stderr)
			}
			if _, err := os.Stat(h.unitPath()); !os.IsNotExist(err) {
				t.Errorf("unit left after the signal: %v", err)
			}
			if h.sys.loaded {
				t.Error("unit left loaded")
			}
		})
	}
	t.Run("after the secret", func(t *testing.T) {
		// A secret is never rolled back once S2 finished.
		h := newHarness(t, "linux")
		ctx, cancel := context.WithCancel(context.Background())
		h.env.Rand = readFunc(func(p []byte) (int, error) {
			n, err := (&fakeRand{}).Read(p)
			cancel()
			return n, err
		})
		if code := Setup(ctx, h.env, []string{"--non-interactive"}); code != ExitSIGINT {
			t.Fatalf("exit %d", code)
		}
		if _, err := os.Stat(h.secretPath()); err != nil {
			t.Errorf("finished secret was removed: %v", err)
		}
		if h.indexOf("systemctl --user enable") >= 0 {
			t.Error("the service step ran after the signal")
		}
	})
}

// Ctrl-C at a prompt ends the run as No, before the step acts: an Enter
// typed after the signal does not take the default Yes, and a read still
// blocked does not hold the run open.
func TestSetupPromptSignal(t *testing.T) {
	for _, tc := range []struct {
		name  string
		block bool
	}{{"enter after the signal", false}, {"read still blocked", true}} {
		t.Run(tc.name, func(t *testing.T) {
			for i := 0; i < 50; i++ {
				h := newHarness(t, "linux")
				ctx, cancel := context.WithCancel(context.Background())
				release := make(chan struct{})
				h.env.StdinTTY = true
				h.env.Stdin = readFunc(func(p []byte) (int, error) {
					cancel()
					if tc.block {
						<-release
						return 0, io.EOF
					}
					return copy(p, "\n"), nil
				})
				code := Setup(ctx, h.env, nil)
				close(release)
				if code != ExitSIGINT {
					t.Fatalf("exit %d, want %d\n%s", code, ExitSIGINT, h.stderr)
				}
				if exists(h.secretPath()) {
					t.Fatal("secret created after Ctrl-C")
				}
				if m := h.mutatingCalls(); len(m) != 0 {
					t.Fatalf("mutating calls after Ctrl-C: %q", m)
				}
			}
		})
	}
}

type readFunc func([]byte) (int, error)

func (f readFunc) Read(p []byte) (int, error) { return f(p) }
