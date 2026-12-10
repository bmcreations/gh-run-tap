package onboard

import (
	"context"
	"encoding/json"
	"errors"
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
			wantStatus(t, r, "D8", StatusWarn, "no public URL")
			wantStatus(t, r, "D12", StatusOK, "no file to load at start")
			wantStatus(t, r, "D11", StatusOK, "idle")
			if len(r.Checks) != 11 {
				t.Errorf("%d checks, want 11 (D10 needs --remote)", len(r.Checks))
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
	hb.RecordPing(0)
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
	ids := []string{"D1", "D2", "D3", "D4", "D5", "D6", "D7", "D8", "D9", "D11", "D12"}
	if len(checks) != len(ids) {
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
		if c["id"] != ids[i] {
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

// D12 golden output for each persist state, a slice 3 daemon, a daemon
// that does not answer, and each file the daemon would refuse to load.
// $DIR is the socket's directory.
func TestDoctorD12(t *testing.T) {
	saved := testkit.Now.Add(-40 * time.Second)
	persist := func(p hub.PersistStatus) *hub.Status {
		return &hub.Status{Rejections: map[string]uint64{}, Persist: &p}
	}
	good := func(t *testing.T, p string) {
		if err := os.WriteFile(p, []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cases := []struct {
		name   string
		file   func(t *testing.T, p string)
		status *hub.Status // nil: the daemon does not answer
		uid    int         // added to the harness uid
		want   string
	}{
		{"absent, nothing loaded", nil, persist(hub.PersistStatus{Loaded: hub.LoadedAbsent}), 0,
			"ok   D12 state file: $DIR/state.json is absent; no file to load at start\n"},
		{"loaded and saved", good, persist(hub.PersistStatus{Loaded: hub.LoadedOK, RestoredRuns: 12, RestoredDedupe: 80, Dropped: 1, LastSaveAt: &saved}), 0,
			"ok   D12 state file: $DIR/state.json is 0600; loaded 12 runs and 80 delivery ids at start, dropped 1; last saved 40s ago\n"},
		{"moved to .bad", good, persist(hub.PersistStatus{Loaded: hub.LoadedBad, LastSaveAt: &saved}), 0,
			"warn D12 state file: $DIR/state.json is 0600; the last load found an unusable file, moved it to $DIR/state.json.bad and started empty; last saved 40s ago\n" +
				"     fix: read the log at $DIR/serve.log for the reason; restart the daemon to clear this warning, and remove $DIR/state.json.bad if you no longer need it\n"},
		{"last save failed", nil, persist(hub.PersistStatus{Loaded: hub.LoadedAbsent, SaveErrors: 3, LastSaveFailed: true}), 0,
			"warn D12 state file: $DIR/state.json is absent; no file to load at start; the last save failed (3 failed saves since start); the daemon keeps state in memory and retries every 60s\n" +
				"     fix: read the log at $DIR/serve.log; check free space and the mode of $DIR\n"},
		{"persistence off", nil, persist(hub.PersistStatus{Loaded: hub.LoadedOff}), 0,
			"warn D12 state file: $DIR/state.json is absent; the daemon runs without a state file, so a restart empties its dedupe set and run cache\n" +
				"     fix: restart the daemon with gh-run-tap serve\n"},
		{"slice 3 daemon", good, &hub.Status{Rejections: map[string]uint64{}}, 0,
			"warn D12 state file: $DIR/state.json is 0600; the daemon reports no state file; it started before this version\n" +
				"     fix: restart the daemon\n"},
		{"daemon down", good, nil, 0,
			"warn D12 state file: $DIR/state.json is 0600; the daemon did not answer, so its last load and save are unknown\n"},
		{"mode 0644", func(t *testing.T, p string) { good(t, p); os.Chmod(p, 0o644) }, persist(hub.PersistStatus{Loaded: hub.LoadedOK}), 0,
			"fail D12 state file: $DIR/state.json has mode 0644, want 0600; the daemon will not load it\n" +
				"     fix: chmod 600 $DIR/state.json\n"},
		{"mode 0400", func(t *testing.T, p string) { good(t, p); os.Chmod(p, 0o400) }, persist(hub.PersistStatus{Loaded: hub.LoadedOK}), 0,
			"fail D12 state file: $DIR/state.json has mode 0400, want 0600; the daemon will not load it\n" +
				"     fix: chmod 600 $DIR/state.json\n"},
		{"another owner", good, persist(hub.PersistStatus{Loaded: hub.LoadedOK}), 1,
			"fail D12 state file: $DIR/state.json is owned by uid $UID, not $OTHER\n" +
				"     fix: remove $DIR/state.json; the daemon writes a new one at its next save\n"},
		{"symlink", func(t *testing.T, p string) {
			target := filepath.Join(t.TempDir(), "real.json")
			good(t, target)
			if err := os.Symlink(target, p); err != nil {
				t.Fatal(err)
			}
		}, persist(hub.PersistStatus{Loaded: hub.LoadedOK}), 0,
			"fail D12 state file: $DIR/state.json is not a regular file\n" +
				"     fix: remove $DIR/state.json; the daemon writes a new one at its next save\n"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := configured(t, "linux")
			d := &doctor{e: h.env}
			d.st, _, _ = readState(h.env.statePath(), h.env.UID)
			dir := filepath.Dir(d.socket())
			if c.file != nil {
				c.file(t, filepath.Join(dir, "state.json"))
			}
			h.env.Probe = func(context.Context, string) (*hub.Status, error) {
				if c.status == nil {
					return nil, errors.New("connection refused")
				}
				return c.status, nil
			}
			uid := h.env.UID
			r := h.report()
			if c.uid != 0 {
				d12 := &doctor{e: h.env, st: d.st}
				h.env.UID = uid + c.uid
				r = Report{Checks: []Check{d12.stateFile(c.status)}}
				h.env.UID = uid
			}
			var b strings.Builder
			Report{Checks: []Check{check(t, r, "D12")}}.writeText(&b)
			got := strings.ReplaceAll(b.String(), dir, "$DIR")
			want := strings.NewReplacer("$UID", strconv.Itoa(uid), "$OTHER", strconv.Itoa(uid+c.uid)).Replace(c.want)
			if got != want {
				t.Errorf("got\n%s\nwant\n%s", got, want)
			}
		})
	}
}

// D12 failing makes doctor exit non-zero; a warning does not.
func TestDoctorD12Exit(t *testing.T) {
	h := configured(t, "linux")
	d := &doctor{e: h.env}
	d.st, _, _ = readState(h.env.statePath(), h.env.UID)
	p := filepath.Join(filepath.Dir(d.socket()), "state.json")
	if err := os.WriteFile(p, []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	if code := h.doctor(); code != ExitFailed {
		t.Errorf("exit %d with a 0644 state file, want %d", code, ExitFailed)
	}
	os.Chmod(p, 0o600)
	h.env.Probe = func(context.Context, string) (*hub.Status, error) {
		return &hub.Status{Rejections: map[string]uint64{}}, nil
	}
	if code := h.doctor(); code != ExitOK {
		t.Errorf("exit %d against a slice 3 daemon, want %d", code, ExitOK)
	}
	if daemon.StateFile != "state.json" {
		t.Errorf("daemon.StateFile = %q", daemon.StateFile)
	}
}

func TestDoctorExitAndUsage(t *testing.T) {
	h := newHarness(t, "linux")
	if code := h.doctor(); code != ExitFailed {
		t.Errorf("unconfigured: exit %d", code)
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
