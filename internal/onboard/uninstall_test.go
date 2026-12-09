package onboard

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

func (h *harness) statePath() string { return filepath.Join(h.home, ".gh-run-tap", "setup.json") }

func exists(p string) bool {
	_, err := os.Lstat(p)
	return err == nil
}

// The default run removes the service and unit file and leaves the secret.
func TestUninstallServiceOnly(t *testing.T) {
	for _, goos := range bothOS {
		t.Run(goos, func(t *testing.T) {
			h := configured(t, goos)
			if code := h.uninstall("--non-interactive"); code != ExitOK {
				t.Fatalf("exit %d\n%s", code, h.stderr)
			}
			if exists(h.unitPath()) || h.sys.loaded {
				t.Error("service left")
			}
			if goos == "darwin" && !h.sys.kcPresent {
				t.Error("secret removed without --secret")
			}
			if goos == "linux" && !exists(h.secretPath()) {
				t.Error("secret file removed without --secret")
			}
			// The created secret is still recorded, so the state file stays.
			st := h.state()
			if st.Service != nil || !st.SecretCreated {
				t.Errorf("state = %+v", st)
			}
		})
	}
}

// --secret removes a secret setup created, then the state file.
func TestUninstallCreatedSecret(t *testing.T) {
	for _, goos := range bothOS {
		t.Run(goos, func(t *testing.T) {
			h := configured(t, goos)
			if code := h.uninstall("--non-interactive", "--secret"); code != ExitOK {
				t.Fatalf("exit %d\n%s", code, h.stderr)
			}
			if h.sys.kcPresent || exists(h.secretPath()) {
				t.Error("secret left")
			}
			if exists(h.statePath()) {
				t.Error("state file left")
			}
		})
	}
}

// A secret setup did not create is left under --non-interactive and
// reported, even with --secret.
func TestUninstallForeignSecret(t *testing.T) {
	h := newHarness(t, "linux")
	h.writeSecretFile(testkit.Secret)
	if code := h.setup("--non-interactive"); code != ExitOK {
		t.Fatal(code)
	}
	h.stdout.Reset()
	if code := h.uninstall("--non-interactive", "--secret"); code != ExitOK {
		t.Fatalf("exit %d", code)
	}
	if !exists(h.secretPath()) {
		t.Error("removed a secret setup did not create")
	}
	if !strings.Contains(h.stdout.String(), "setup did not create it") {
		t.Errorf("not reported:\n%s", h.stdout)
	}
	if exists(h.statePath()) {
		t.Error("state file left although nothing setup created remains")
	}

	// Interactively it takes a typed yes.
	h2 := newHarness(t, "linux")
	h2.writeSecretFile(testkit.Secret)
	h2.interactive("y")
	if code := h2.uninstall("--secret"); code != ExitOK {
		t.Fatalf("exit %d", code)
	}
	if exists(h2.secretPath()) {
		t.Error("typed yes did not remove the secret")
	}
}

// B13: a skill file is removed only when its hash matches the record.
func TestUninstallSkillHash(t *testing.T) {
	h := configured(t, "linux")
	dir := filepath.Join(h.home, ".agents", "skills", "gh-run-tap")
	os.MkdirAll(dir, 0o755)
	same := filepath.Join(dir, "SKILL.md")
	edited := filepath.Join(h.home, ".claude", "skills", "gh-run-tap", "SKILL.md")
	os.MkdirAll(filepath.Dir(edited), 0o755)
	body := []byte("---\nname: gh-run-tap\n---\n")
	os.WriteFile(same, body, 0o644)
	os.WriteFile(edited, append(body, "local note\n"...), 0o644)
	sum := sha256.Sum256(body)
	st := h.state()
	st.Skills = []SkillState{{Path: same, SHA256: hex.EncodeToString(sum[:])}, {Path: edited, SHA256: hex.EncodeToString(sum[:])}}
	if err := writeState(h.statePath(), st); err != nil {
		t.Fatal(err)
	}

	h.uninstall("--non-interactive")
	if !exists(same) {
		t.Error("skill removed without --skill")
	}
	if code := h.uninstall("--non-interactive", "--skill"); code != ExitOK {
		t.Fatalf("exit %d\n%s", code, h.stderr)
	}
	if exists(same) {
		t.Error("matching skill file left")
	}
	if !exists(edited) {
		t.Error("edited skill file removed")
	}
	if got := h.state().Skills; len(got) != 1 || got[0].Path != edited {
		t.Errorf("recorded skills = %+v", got)
	}
}

// B13: --dry-run changes nothing and runs only read-only probes.
func TestUninstallDryRun(t *testing.T) {
	for _, goos := range bothOS {
		t.Run(goos, func(t *testing.T) {
			h := configured(t, goos)
			snap := h.snapshot()
			kc := h.sys.kcPresent
			if code := h.uninstall("--dry-run", "--secret", "--skill"); code != ExitOK {
				t.Fatalf("exit %d\n%s", code, h.stderr)
			}
			if !reflect.DeepEqual(snap, h.snapshot()) {
				t.Error("home tree changed")
			}
			if !h.sys.loaded || h.sys.kcPresent != kc {
				t.Error("service or Keychain changed")
			}
			for _, c := range h.sys.calls() {
				if !readOnly(c.cmd) {
					t.Errorf("not read-only: %s", c)
				}
			}
			out := h.stdout.String()
			if !strings.Contains(out, "would: service") || !strings.Contains(out, "would: secret") {
				t.Errorf("plan:\n%s", out)
			}
		})
	}
}

func TestUninstallUsage(t *testing.T) {
	h := newHarness(t, "linux")
	if code := h.uninstall("--non-interactive", "--hooks"); code != ExitUsage {
		t.Errorf("--hooks: exit %d", code)
	}
	if !strings.Contains(h.stderr.String(), "not available in this build") {
		t.Errorf("stderr: %s", h.stderr)
	}
	if code := h.uninstall(); code != ExitUsage {
		t.Errorf("piped stdin: exit %d", code)
	}
	if len(h.sys.calls()) != 0 {
		t.Errorf("calls: %v", h.callNames())
	}
}

// Uninstall on a fresh home is a no-op that succeeds.
func TestUninstallNothingInstalled(t *testing.T) {
	h := newHarness(t, "darwin")
	if code := h.uninstall("--non-interactive", "--secret"); code != ExitOK {
		t.Fatalf("exit %d\n%s", code, h.stderr)
	}
	if got := h.mutatingCalls(); len(got) > 0 {
		t.Errorf("mutating calls: %q", got)
	}
}

// A failed service stop leaves the secret and the state untouched.
func TestUninstallStopFailureKeepsSecret(t *testing.T) {
	h := configured(t, "linux")
	h.sys.noUserManager = true
	if code := h.uninstall("--non-interactive", "--secret"); code != ExitFailed {
		t.Fatalf("exit %d", code)
	}
	if !exists(h.secretPath()) || !exists(h.statePath()) {
		t.Error("secret or state removed after a failed service step")
	}
}

// A systemd unit in a restart loop, or stopped after a failure, is not
// active but still enabled. Uninstall disables it so no
// default.target.wants link outlives the unit file.
func TestUninstallEnabledNotActive(t *testing.T) {
	h := configured(t, "linux")
	h.sys.loaded, h.sys.activeState = false, "failed"

	if code := h.uninstall("--dry-run"); code != ExitOK {
		t.Fatalf("dry run: exit %d", code)
	}
	if !strings.Contains(h.stdout.String(), `"disable", "--now"`) {
		t.Errorf("plan does not disable the unit:\n%s", h.stdout)
	}
	h.stdout.Reset()

	if code := h.uninstall("--non-interactive"); code != ExitOK {
		t.Fatalf("exit %d\n%s", code, h.stderr)
	}
	if h.indexOf("systemctl --user disable --now") < 0 || h.sys.enabled {
		t.Errorf("unit left enabled: %q", h.callNames())
	}
	if exists(h.unitPath()) {
		t.Error("unit file left")
	}

	// A unit file systemd never loaded: disable answers "not loaded",
	// which counts as done.
	h2 := configured(t, "linux")
	h2.sys.loaded, h2.sys.enabled = false, false
	if code := h2.uninstall("--non-interactive"); code != ExitOK {
		t.Fatalf("not loaded: exit %d\n%s", code, h2.stderr)
	}
	if exists(h2.unitPath()) {
		t.Error("unit file left")
	}
}

// A Keychain query that fails is not an absent secret: uninstall exits 1
// and keeps what setup.json records.
func TestUninstallKeychainQueryFails(t *testing.T) {
	h := configured(t, "darwin")
	h.sys.kcLocked = true
	if code := h.uninstall("--non-interactive", "--secret"); code != ExitFailed {
		t.Fatalf("exit %d", code)
	}
	if !strings.Contains(h.stderr.String(), "querying the Keychain") {
		t.Errorf("stderr:\n%s", h.stderr)
	}
	st := h.state()
	if st.SecretStore != StoreKeychain || !st.SecretCreated {
		t.Errorf("state = %+v", st)
	}
	if !h.sys.kcPresent {
		t.Error("Keychain item removed")
	}
}

// Only the store setup created goes with --secret. A Keychain item made
// by hand next to it is foreign: under --non-interactive it is left and
// reported, and the run exits 0.
func TestUninstallForeignStoreBesideCreated(t *testing.T) {
	h := newHarness(t, "darwin")
	if code := h.setup("--non-interactive", "--secret-store", "file"); code != ExitOK {
		t.Fatalf("setup: exit %d\n%s", code, h.stderr)
	}
	if st := h.state(); st.SecretStore != StoreFile || !st.SecretCreated {
		t.Fatalf("state = %+v", st)
	}
	h.sys.kcPresent, h.sys.kcValue = true, testkit.Secret
	h.stdout.Reset()
	if code := h.uninstall("--non-interactive", "--secret"); code != ExitOK {
		t.Fatalf("exit %d\n%s", code, h.stderr)
	}
	if exists(h.secretPath()) {
		t.Error("the file setup created was left")
	}
	if !h.sys.kcPresent {
		t.Error("removed a Keychain item setup did not create")
	}
	out := h.stdout.String()
	if !strings.Contains(out, "secret: left in the Keychain: setup did not create it") {
		t.Errorf("not reported:\n%s", out)
	}

	// At a terminal the foreign item takes its own typed yes.
	h2 := newHarness(t, "darwin")
	if code := h2.setup("--non-interactive", "--secret-store", "file"); code != ExitOK {
		t.Fatal(code)
	}
	h2.sys.kcPresent, h2.sys.kcValue = true, testkit.Secret
	h2.interactive("n")
	if code := h2.uninstall("--secret"); code != ExitOK {
		t.Fatalf("exit %d", code)
	}
	if exists(h2.secretPath()) || !h2.sys.kcPresent {
		t.Errorf("file left %v, Keychain removed %v", exists(h2.secretPath()), !h2.sys.kcPresent)
	}
}
