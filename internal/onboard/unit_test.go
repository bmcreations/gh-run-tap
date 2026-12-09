package onboard

import (
	"bytes"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

var update = flag.Bool("update", false, "rewrite the golden files in testdata")

// goldenSpec uses fixed paths so the goldens do not depend on the machine.
func goldenSpec(hosts ...string) UnitSpec {
	return UnitSpec{
		Binary:     "/opt/homebrew/bin/gh-run-tap",
		Port:       DefaultPort,
		LogFile:    "/Users/tester/.gh-run-tap/serve.log",
		AllowHosts: hosts,
	}
}

var twoHosts = []string{"mac.tail1234.ts.net", "hooks.example.com:8443"}

func golden(t *testing.T, name string, got []byte) {
	t.Helper()
	path := filepath.Join("testdata", name)
	if *update {
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (run go test -update to create it)", err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("%s differs from the golden file:\n--- got\n%s\n--- want\n%s", name, got, want)
	}
}

// B8: goldens with zero and two allow-hosts, and no environment block,
// credential directive, secret or smee URL in either file.
func TestRenderGoldens(t *testing.T) {
	for _, tc := range []struct {
		name  string
		hosts []string
	}{{"0", nil}, {"2", twoHosts}} {
		u := goldenSpec(tc.hosts...)
		plist, err := RenderPlist(u)
		if err != nil {
			t.Fatal(err)
		}
		unit, err := RenderSystemd(u)
		if err != nil {
			t.Fatal(err)
		}
		golden(t, "launchd-"+tc.name+".plist", plist)
		golden(t, "systemd-"+tc.name+".service", unit)
		for _, b := range [][]byte{plist, unit} {
			s := string(b)
			for _, bad := range []string{"EnvironmentVariables", "Environment=", "EnvironmentFile", "LoadCredential", "SetCredential", "smee.io", testkit.Secret, generated, "GH_RUN_TAP_SECRET"} {
				if strings.Contains(s, bad) {
					t.Errorf("%s-host unit contains %q", tc.name, bad)
				}
			}
			if got := strings.Count(s, "--allow-host"); got != len(tc.hosts) {
				t.Errorf("%s-host unit has %d --allow-host flags", tc.name, got)
			}
		}
	}
}

func TestUnitSpecArgs(t *testing.T) {
	got := strings.Join(goldenSpec(twoHosts...).Args(), " ")
	want := "/opt/homebrew/bin/gh-run-tap serve --port 18470 --log-file /Users/tester/.gh-run-tap/serve.log --allow-host mac.tail1234.ts.net --allow-host hooks.example.com:8443"
	if got != want {
		t.Errorf("Args = %s\nwant %s", got, want)
	}
	u := goldenSpec()
	u.Socket = "/tmp/x/tap.sock"
	if got := strings.Join(u.Args(), " "); !strings.Contains(got, "--socket /tmp/x/tap.sock") {
		t.Errorf("a non-default socket is not passed: %s", got)
	}
}

func TestUnitSpecValidate(t *testing.T) {
	bad := map[string]func(*UnitSpec){
		"relative binary":   func(u *UnitSpec) { u.Binary = "gh-run-tap" },
		"newline in binary": func(u *UnitSpec) { u.Binary = "/opt/bin/gh\nExecStartPre=/bin/sh" },
		"NUL in log":        func(u *UnitSpec) { u.LogFile = "/a\x00b" },
		"relative log":      func(u *UnitSpec) { u.LogFile = "serve.log" },
		"port 0":            func(u *UnitSpec) { u.Port = 0 },
		"port 70000":        func(u *UnitSpec) { u.Port = 70000 },
		"five hosts":        func(u *UnitSpec) { u.AllowHosts = []string{"a", "b", "c", "d", "e"} },
		"host with space":   func(u *UnitSpec) { u.AllowHosts = []string{"a b"} },
		"host with slash":   func(u *UnitSpec) { u.AllowHosts = []string{"a/b"} },
		"host with quote":   func(u *UnitSpec) { u.AllowHosts = []string{`a"b`} },
		"host smee":         func(u *UnitSpec) { u.AllowHosts = []string{"https://smee.io/abc"} },
	}
	for name, mut := range bad {
		u := goldenSpec()
		mut(&u)
		if err := u.Validate(); err == nil {
			t.Errorf("%s: Validate accepted it", name)
		}
		if _, err := RenderPlist(u); err == nil {
			t.Errorf("%s: RenderPlist accepted it", name)
		}
		if _, err := RenderSystemd(u); err == nil {
			t.Errorf("%s: RenderSystemd accepted it", name)
		}
	}
	if err := goldenSpec(twoHosts...).Validate(); err != nil {
		t.Errorf("valid spec refused: %v", err)
	}
}

// A path with a space, &, %, $ and " survives both renderers and reads
// back as the same binary.
func TestRenderEscaping(t *testing.T) {
	u := goldenSpec()
	u.Binary = `/Users/a b/R&D 100% $HOME "q"/gh-run-tap`
	u.LogFile = "/Users/a b/.gh-run-tap/serve.log"
	plist, err := RenderPlist(u)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(plist), "R&amp;D 100% $HOME &#34;q&#34;") {
		t.Errorf("plist does not escape &:\n%s", plist)
	}
	if got, err := unitBinary(kindLaunchd, plist); err != nil || got != u.Binary {
		t.Errorf("plist binary = %q, %v", got, err)
	}
	unit, err := RenderSystemd(u)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(unit), `"/Users/a b/R&D 100%% $$HOME \"q\"/gh-run-tap"`) {
		t.Errorf("unit does not quote the binary or escape %%, $ and \":\n%s", unit)
	}
	if got, err := unitBinary(kindSystemd, unit); err != nil || got != u.Binary {
		t.Errorf("unit binary = %q, %v", got, err)
	}
}

// B10: the platform's own tool accepts the rendered file. Both checks are
// read-only and skip when the tool is absent.
func TestRenderedUnitsLint(t *testing.T) {
	dir := t.TempDir()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	u := goldenSpec(twoHosts...)
	u.Binary = exe
	u.LogFile = filepath.Join(dir, "serve.log")

	t.Run("plutil", func(t *testing.T) {
		if runtime.GOOS != "darwin" {
			t.Skip("plutil is macOS only")
		}
		b, err := RenderPlist(u)
		if err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(dir, Label+".plist")
		if err := os.WriteFile(p, b, 0o644); err != nil {
			t.Fatal(err)
		}
		out, err := exec.Command("plutil", "-lint", p).CombinedOutput()
		t.Logf("plutil -lint: %s", out)
		if err != nil {
			t.Fatalf("plutil -lint refused the plist: %v", err)
		}
	})

	t.Run("systemd-analyze", func(t *testing.T) {
		tool, err := exec.LookPath("systemd-analyze")
		if err != nil {
			t.Skip("systemd-analyze is not installed")
		}
		b, err := RenderSystemd(u)
		if err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(dir, UnitName)
		if err := os.WriteFile(p, b, 0o644); err != nil {
			t.Fatal(err)
		}
		// --user first; a runner with no user manager cannot use it, so
		// the system manager's verify is the fallback. It parses the same
		// unit syntax and does not need a bus.
		var out []byte
		for _, args := range [][]string{{"verify", "--user", p}, {"verify", p}} {
			out, err = exec.Command(tool, args...).CombinedOutput()
			t.Logf("systemd-analyze %s: %v\n%s", strings.Join(args[:len(args)-1], " "), err, out)
			if err == nil {
				return
			}
			if !noManager(out) {
				break
			}
		}
		// A complaint about our unit fails the test; anything else means
		// the runner cannot verify, and the skip says why.
		if strings.Contains(string(out), UnitName) && !noManager(out) {
			t.Fatalf("systemd-analyze refused the unit: %v", err)
		}
		t.Skipf("systemd-analyze cannot verify on this runner: %v: %s", err, bytes.TrimSpace(out))
	})
}

// noManager matches systemd-analyze's output when the runner has no
// manager to verify against, as opposed to a fault in the unit.
func noManager(out []byte) bool {
	for _, env := range []string{"Failed to connect to bus", "XDG_RUNTIME_DIR", "Failed to initialize manager", "No medium found", "Failed to create /user.slice", "Failed to setup working directory"} {
		if bytes.Contains(out, []byte(env)) {
			return true
		}
	}
	return false
}
