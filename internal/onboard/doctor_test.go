package onboard

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/secret"
	"github.com/bmcreations/gh-run-tap/internal/tapsock"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

// configured returns a harness on goos after a successful setup.
func configured(t *testing.T, goos string) *harness {
	t.Helper()
	h := newHarness(t, goos)
	if code := h.setup("--non-interactive"); code != ExitOK {
		t.Fatalf("setup: exit %d\n%s", code, h.stderr)
	}
	h.stdout.Reset()
	h.stderr.Reset()
	h.sys.reset()
	return h
}

func (h *harness) report() Report {
	h.t.Helper()
	return runDoctor(context.Background(), h.env, doctorOpts{})
}

func check(t *testing.T, r Report, id string) Check {
	t.Helper()
	for _, c := range r.Checks {
		if c.ID == id {
			return c
		}
	}
	t.Fatalf("no check %s", id)
	return Check{}
}

func wantStatus(t *testing.T, r Report, id, status, detail string) {
	t.Helper()
	c := check(t, r, id)
	if c.Status != status || !strings.Contains(c.Detail, detail) {
		t.Errorf("%s = %s %q, want %s containing %q", id, c.Status, c.Detail, status, detail)
	}
	if c.Status != StatusOK && c.Status != StatusWarn && c.Status != StatusFail {
		t.Errorf("%s has status %q", id, c.Status)
	}
}

func TestDoctorPass(t *testing.T) {
	for _, goos := range bothOS {
		t.Run(goos, func(t *testing.T) {
			h := configured(t, goos)
			if code := h.doctor(); code != ExitOK {
				t.Fatalf("exit %d\n%s", code, h.stdout)
			}
			r := h.report()
			wantStatus(t, r, "D1", StatusOK, "the unit runs this file")
			wantStatus(t, r, "D2", StatusOK, "stream yes, wait yes, t3 yes")
			wantStatus(t, r, "D4", StatusOK, "")
			wantStatus(t, r, "D5", StatusOK, "loaded")
			wantStatus(t, r, "D6", StatusOK, "answered")
			if goos == "darwin" {
				wantStatus(t, r, "D3", StatusOK, "the Keychain")
			} else {
				wantStatus(t, r, "D3", StatusOK, h.secretPath())
			}
			if len(r.Checks) != 7 {
				t.Errorf("%d checks, want 7 (D8 to D10 are not in this build)", len(r.Checks))
			}
		})
	}
}

// D1 warns when the unit runs another file and fails when that file is
// gone.
func TestDoctorD1(t *testing.T) {
	h := configured(t, "linux")
	other := filepath.Join(filepath.Dir(h.bin), "other")
	os.WriteFile(other, []byte("x"), 0o755)
	h.env.Executable = func() (string, error) { return other, nil }
	h.env.LookPath = func(n string) (string, error) {
		if n == "systemctl" {
			return "/usr/bin/systemctl", nil
		}
		return other, nil
	}
	wantStatus(t, h.report(), "D1", StatusWarn, "different file")
	os.Remove(h.bin)
	r := h.report()
	wantStatus(t, r, "D1", StatusFail, "does not exist")
	if r.OK {
		t.Error("report OK with a missing unit binary")
	}
}

// D2 is informational: a build without stream, wait and t3 still exits 0.
func TestDoctorD2WithoutAgentCommands(t *testing.T) {
	h := configured(t, "linux")
	h.env.Commands = []string{"serve", "mcp", "version", "setup", "doctor", "uninstall"}
	if code := h.doctor(); code != ExitOK {
		t.Fatalf("exit %d\n%s", code, h.stdout)
	}
	wantStatus(t, h.report(), "D2", StatusOK, "stream no, wait no, t3 no")
}

func TestDoctorD3(t *testing.T) {
	t.Run("none", func(t *testing.T) {
		h := newHarness(t, "linux")
		wantStatus(t, h.report(), "D3", StatusFail, "no source")
	})
	t.Run("short", func(t *testing.T) {
		h := newHarness(t, "linux")
		h.writeSecretFile("short")
		wantStatus(t, h.report(), "D3", StatusFail, "shorter than")
	})
	t.Run("two sources", func(t *testing.T) {
		h := newHarness(t, "darwin")
		h.sys.kcPresent, h.sys.kcValue = true, testkit.Secret
		h.writeSecretFile(testkit.Secret)
		wantStatus(t, h.report(), "D3", StatusWarn, "the Keychain and")
	})
	t.Run("env only", func(t *testing.T) {
		h := newHarness(t, "linux")
		h.env.Getenv = func(k string) string {
			if k == secret.EnvVar {
				return testkit.Secret
			}
			return ""
		}
		wantStatus(t, h.report(), "D3", StatusWarn, "does not see")
	})
}

func TestDoctorD4(t *testing.T) {
	h := newHarness(t, "linux")
	wantStatus(t, h.report(), "D4", StatusOK, "no secret file")
	h.writeSecretFile(testkit.Secret)
	wantStatus(t, h.report(), "D4", StatusOK, "0600")
	os.Chmod(h.secretPath(), 0o644)
	wantStatus(t, h.report(), "D4", StatusFail, "mode 0644")
	os.Chmod(h.secretPath(), 0o600)
	os.Chmod(filepath.Dir(h.secretPath()), 0o755)
	wantStatus(t, h.report(), "D4", StatusFail, "mode 0755")
}

func TestDoctorD5(t *testing.T) {
	for _, goos := range bothOS {
		t.Run(goos, func(t *testing.T) {
			h := configured(t, goos)
			b, _ := os.ReadFile(h.unitPath())
			os.WriteFile(h.unitPath(), append(b, '\n'), 0o644)
			wantStatus(t, h.report(), "D5", StatusWarn, "differs")
			h.sys.loaded, h.sys.enabled = false, false
			wantStatus(t, h.report(), "D5", StatusFail, "not loaded")
			os.Remove(h.unitPath())
			wantStatus(t, h.report(), "D5", StatusFail, "absent")
		})
	}
}

// A systemd unit in a restart loop, or stopped after a failure, is
// enabled but not active. D5 names that and the last exit status, apart
// from a unit that is not installed.
func TestDoctorD5EnabledNotActive(t *testing.T) {
	h := configured(t, "linux")
	h.sys.loaded, h.sys.activeState, h.sys.lastExit = false, "failed", "1"
	r := h.report()
	wantStatus(t, r, "D5", StatusFail, "enabled but not active (restart loop?); state failed; last exit status 1")
	if fix := check(t, r, "D5").Fix; !strings.Contains(fix, "journalctl --user -u "+UnitName) {
		t.Errorf("D5 fix = %q", fix)
	}
}

// setup --no-service records the skip, so D5 warns instead of failing on
// the missing unit, and D6 says to start the daemon by hand.
func TestDoctorNoService(t *testing.T) {
	for _, goos := range bothOS {
		t.Run(goos, func(t *testing.T) {
			h := newHarness(t, goos)
			h.setup("--non-interactive", "--no-service")
			if !h.state().ServiceSkipped {
				t.Fatal("state does not record --no-service")
			}
			r := h.report()
			wantStatus(t, r, "D5", StatusWarn, "skipped (--no-service)")
			wantStatus(t, r, "D6", StatusFail, "no answer")
			if fix := check(t, r, "D6").Fix; !strings.Contains(fix, "start gh-run-tap serve yourself") {
				t.Errorf("D6 fix = %q", fix)
			}
		})
	}
}

// An unreadable setup.json is reported on D5 as a warn, never hidden and
// never lowering a fail.
func TestDoctorUnreadableState(t *testing.T) {
	h := configured(t, "linux")
	if err := os.WriteFile(h.statePath(), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	r := h.report()
	wantStatus(t, r, "D5", StatusWarn, "setup.json was not read")
	if fix := check(t, r, "D5").Fix; !strings.Contains(fix, "aside") {
		t.Errorf("D5 fix = %q", fix)
	}
	h.sys.loaded, h.sys.enabled = false, false
	wantStatus(t, h.report(), "D5", StatusFail, "setup.json was not read")
}

func TestDoctorD6D7(t *testing.T) {
	h := configured(t, "linux")
	h.sys.broken = true
	r := h.report()
	wantStatus(t, r, "D6", StatusFail, "no answer")
	wantStatus(t, r, "D7", StatusWarn, "skipped")

	h.sys.broken = false
	wantStatus(t, h.report(), "D7", StatusWarn, "no ping yet")
	ping := h.now.Add(-90 * time.Second)
	h.env.Probe = func(context.Context, string) (*hub.Status, error) {
		return &hub.Status{StartedAt: h.now.Add(-time.Hour), LastPingAt: &ping,
			Rejections: map[string]uint64{"signature": 2, "host": 0}}, nil
	}
	r = h.report()
	wantStatus(t, r, "D7", StatusOK, "last ping 1m30s ago")
	wantStatus(t, r, "D7", StatusOK, "rejections: signature 2")
	if strings.Contains(check(t, r, "D7").Detail, "host") {
		t.Error("D7 lists a zero counter")
	}
}

// D6 against a real Slice 1 socket server, through DefaultProbe.
func TestDoctorD6RealSocket(t *testing.T) {
	h := newHarness(t, "linux")
	sock := filepath.Join(testkit.SocketDir(t), "tap.sock")
	hb := hub.New(testkit.Clock(testkit.Now))
	srv, err := tapsock.Listen(sock, hb, testkit.Logger())
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve()
	t.Cleanup(func() { srv.Close() })
	hb.RecordPing()
	h.env.Probe = DefaultProbe
	r := runDoctor(context.Background(), h.env, doctorOpts{socket: sock})
	wantStatus(t, r, "D6", StatusOK, sock)
	wantStatus(t, r, "D7", StatusOK, "last ping")

	r = runDoctor(context.Background(), h.env, doctorOpts{socket: filepath.Join(filepath.Dir(sock), "none.sock")})
	wantStatus(t, r, "D6", StatusFail, "no answer")
}

// --json matches its schema: ok, then checks with id, name, status,
// detail and an optional fix.
func TestDoctorJSON(t *testing.T) {
	h := configured(t, "darwin")
	if code := h.doctor("--json"); code != ExitOK {
		t.Fatalf("exit %d", code)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(h.stdout.Bytes(), &raw); err != nil {
		t.Fatalf("%v\n%s", err, h.stdout)
	}
	if len(raw) != 2 || raw["ok"] == nil || raw["checks"] == nil {
		t.Errorf("top-level keys: %s", h.stdout)
	}
	var checks []map[string]any
	json.Unmarshal(raw["checks"], &checks)
	if len(checks) != 7 {
		t.Fatalf("%d checks", len(checks))
	}
	for i, c := range checks {
		for k := range c {
			switch k {
			case "id", "name", "status", "detail", "fix":
			default:
				t.Errorf("check %d has key %q", i, k)
			}
		}
		if c["id"] != "D"+string(rune('1'+i)) {
			t.Errorf("check %d id = %v", i, c["id"])
		}
		for _, k := range []string{"id", "name", "status", "detail"} {
			if _, ok := c[k].(string); !ok {
				t.Errorf("check %d %s = %v", i, k, c[k])
			}
		}
	}
	var ok bool
	if err := json.Unmarshal(raw["ok"], &ok); err != nil || !ok {
		t.Errorf("ok = %s", raw["ok"])
	}
}

func TestDoctorExitAndUsage(t *testing.T) {
	h := newHarness(t, "linux")
	if code := h.doctor(); code != ExitFailed {
		t.Errorf("unconfigured: exit %d", code)
	}
	if code := h.doctor("--remote"); code != ExitUsage {
		t.Errorf("--remote: exit %d", code)
	}
	if !strings.Contains(h.stderr.String(), "not available in this build") {
		t.Errorf("stderr: %s", h.stderr)
	}
	if code := h.doctor("--socket", "rel"); code != ExitUsage {
		t.Errorf("relative socket: exit %d", code)
	}
}

// doctor is read-only: it never runs a mutating command.
func TestDoctorReadOnly(t *testing.T) {
	for _, goos := range bothOS {
		h := configured(t, goos)
		snap := h.snapshot()
		h.doctor()
		if got := h.mutatingCalls(); len(got) > 0 {
			t.Errorf("%s: mutating calls %q", goos, got)
		}
		if snap2 := h.snapshot(); len(snap2) != len(snap) {
			t.Errorf("%s: files changed", goos)
		}
	}
}

func TestDoctorUnsupportedOS(t *testing.T) {
	h := newHarness(t, "windows")
	wantStatus(t, h.report(), "D5", StatusFail, "not supported")
	if code := h.setup("--non-interactive"); code != ExitFailed {
		t.Errorf("setup on windows: exit %d", code)
	}
}
