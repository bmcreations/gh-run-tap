package onboard

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/reconcile"
	"github.com/bmcreations/gh-run-tap/internal/secret"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

func TestMain(m *testing.M) { os.Exit(testkit.Main(m)) }

// fakeRand yields bytes 0x00, 0x01, ... so the generated secret is a known
// 64-character value the leak scan can look for.
type fakeRand struct{ n byte }

func (r *fakeRand) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = r.n
		r.n++
	}
	return len(p), nil
}

// generated is the secret fakeRand produces.
var generated = func() string {
	b := make([]byte, SecretBytes)
	(&fakeRand{}).Read(b)
	return hex.EncodeToString(b)
}()

// call is one recorded command and what the fake replied.
type call struct {
	cmd sysexec.Cmd
	res sysexec.Result
}

func (c call) String() string { return filepath.Base(c.cmd.Path) + " " + strings.Join(c.cmd.Args, " ") }

// fakeSys models security, launchctl, systemctl, gh (fakeGH) and
// tailscale (fakeTS). Any other program fails the test: no test may reach
// GitHub or a real tunnel.
type fakeSys struct {
	t   *testing.T
	h   *harness
	mu  sync.Mutex
	log []call

	kcPresent bool
	kcValue   string
	// kcLocked makes the existence query fail as a locked Keychain or a
	// timed-out security run does.
	kcLocked bool

	loaded    bool
	startedAt time.Time
	// broken keeps the daemon from answering although the unit is loaded.
	broken bool
	// noUserManager makes every systemctl --user call fail as it does
	// with no user bus.
	noUserManager bool
	// failBootstrap makes the next bootstrap or enable fail.
	failBootstrap bool
	// failStop makes the next bootout or disable fail, after the unit
	// has stopped, as a stop that times out does.
	failStop bool
	// bootoutLag keeps launchd listing a booted-out job, and refusing to
	// bootstrap it, for that long after the bootout: the daemon is
	// already down, but launchd has not finished tearing the job down.
	bootoutLag  time.Duration
	listedUntil time.Time
	// enabled is systemd's unit file state, apart from loaded (active):
	// a unit in a restart loop is enabled but not active.
	enabled bool
	// activeState and lastExit override systemctl show's ActiveState
	// and ExecMainStatus while the unit is not active.
	activeState, lastExit string
	// onRun runs after each call, outside the lock.
	onRun func(c sysexec.Cmd)

	gh *fakeGH
	ts *fakeTS
}

func (f *fakeSys) Run(ctx context.Context, c sysexec.Cmd) (sysexec.Result, error) {
	// No command may reset anything: tailscale reset clears every serve
	// and Funnel config on the node, not only setup's.
	for _, a := range c.Args {
		if strings.Contains(a, "reset") {
			f.t.Errorf("argv contains reset: %s %q", c.Path, c.Args)
		}
	}
	f.mu.Lock()
	var res sysexec.Result
	var err error
	if c.Path == tsBin && f.ts != nil && f.ts.hangs(c) {
		// A real hang ends at runWithin's deadline; skip the wait.
		res, err = sysexec.Result{ExitCode: -1}, context.DeadlineExceeded
	} else {
		res = f.reply(c)
	}
	f.log = append(f.log, call{cmd: c, res: res})
	hook := f.onRun
	f.mu.Unlock()
	if hook != nil {
		hook(c)
	}
	return res, err
}

func (f *fakeSys) reply(c sysexec.Cmd) sysexec.Result {
	a := c.Args
	switch c.Path {
	case ghBin:
		return f.gh.reply(c)
	case tsBin:
		if f.ts != nil {
			if res, ok := f.ts.reply(c); ok {
				return res
			}
		}
	case secret.SecurityPath:
		switch {
		case len(a) > 0 && a[0] == "find-generic-password":
			if f.kcLocked {
				return sysexec.Result{ExitCode: 36, Stderr: []byte("User interaction is not allowed.")}
			}
			if !f.kcPresent {
				return sysexec.Result{ExitCode: 44}
			}
			if a[len(a)-1] == "-w" {
				return sysexec.Result{Stdout: []byte(f.kcValue + "\n")}
			}
			return sysexec.Result{Stdout: []byte("keychain: \"login.keychain-db\"\nclass: \"genp\"\n")}
		case len(a) == 1 && a[0] == "-i":
			line := strings.TrimSuffix(string(c.Stdin), "\n")
			pre := "add-generic-password -s " + secret.KeychainService + " -a " + secret.KeychainAccount + " -w "
			if !strings.HasPrefix(line, pre) || f.kcPresent {
				return sysexec.Result{ExitCode: 45}
			}
			f.kcPresent, f.kcValue = true, strings.TrimPrefix(line, pre)
			return sysexec.Result{}
		case len(a) > 0 && a[0] == "delete-generic-password":
			if !f.kcPresent {
				return sysexec.Result{ExitCode: 44}
			}
			f.kcPresent, f.kcValue = false, ""
			return sysexec.Result{}
		}
	case LaunchctlPath:
		dom := "gui/" + strconv.Itoa(f.h.env.UID)
		svc := dom + "/" + Label
		switch {
		case len(a) == 2 && a[0] == "print" && a[1] == svc:
			if !f.loaded && !f.h.now.Before(f.listedUntil) {
				return sysexec.Result{ExitCode: 113, Stderr: []byte("Could not find service")}
			}
			return sysexec.Result{Stdout: []byte(svc + " = {\n\tstate = running\n\tlast exit code = 0\n}\n")}
		case len(a) == 3 && a[0] == "bootstrap" && a[1] == dom:
			if f.loaded || f.h.now.Before(f.listedUntil) {
				return sysexec.Result{ExitCode: 5, Stderr: []byte("Bootstrap failed: 5: Input/output error")}
			}
			if f.failBootstrap {
				f.failBootstrap = false
				return sysexec.Result{ExitCode: 5, Stderr: []byte("Bootstrap failed: 5: Input/output error")}
			}
			f.loaded, f.startedAt = true, f.h.now
			f.gh.restart()
			return sysexec.Result{}
		case len(a) == 2 && a[0] == "bootout" && a[1] == svc:
			if !f.loaded {
				return sysexec.Result{ExitCode: 3}
			}
			f.loaded = false
			f.listedUntil = f.h.now.Add(f.bootoutLag)
			if f.failStop {
				f.failStop = false
				return sysexec.Result{ExitCode: 5, Stderr: []byte("Boot-out failed: 5: Input/output error")}
			}
			return sysexec.Result{}
		}
	case "/usr/bin/systemctl":
		if f.noUserManager {
			return sysexec.Result{ExitCode: 1, Stderr: []byte("Failed to connect to bus: No medium found")}
		}
		s := strings.Join(a, " ")
		switch s {
		case "--user is-active " + UnitName:
			if f.loaded {
				return sysexec.Result{Stdout: []byte("active\n")}
			}
			return sysexec.Result{ExitCode: 3, Stdout: []byte("inactive\n")}
		case "--user daemon-reload":
			return sysexec.Result{}
		case "--user enable --now " + UnitName:
			if f.failBootstrap {
				f.failBootstrap = false
				return sysexec.Result{ExitCode: 1, Stderr: []byte("Job failed")}
			}
			f.loaded, f.enabled, f.startedAt = true, true, f.h.now
			f.gh.restart()
			return sysexec.Result{}
		case "--user disable --now " + UnitName:
			if !f.loaded && !f.enabled {
				return sysexec.Result{ExitCode: 5, Stderr: []byte("Failed to disable unit: Unit " + UnitName + " not loaded.")}
			}
			f.loaded, f.enabled = false, false
			if f.failStop {
				f.failStop = false
				return sysexec.Result{ExitCode: 1, Stderr: []byte("Job for " + UnitName + " canceled.")}
			}
			return sysexec.Result{}
		case "--user show " + UnitName + " --property=LoadState,ActiveState,UnitFileState,ExecMainStatus":
			state, exit, file := "inactive", "0", "disabled"
			if f.loaded {
				state = "active"
			} else if f.activeState != "" {
				state = f.activeState
			}
			if !f.loaded && f.lastExit != "" {
				exit = f.lastExit
			}
			if f.enabled || f.loaded {
				file = "enabled"
			}
			return sysexec.Result{Stdout: []byte("LoadState=loaded\nActiveState=" + state + "\nUnitFileState=" + file + "\nExecMainStatus=" + exit + "\n")}
		}
	}
	f.t.Errorf("unexpected command: %s %q", c.Path, a)
	return sysexec.Result{ExitCode: 127}
}

func (f *fakeSys) calls() []call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]call(nil), f.log...)
}

func (f *fakeSys) reset() {
	f.mu.Lock()
	f.log = nil
	f.mu.Unlock()
}

// mutating reports whether c changes anything outside the process.
func mutating(c sysexec.Cmd) bool {
	a := c.Args
	switch c.Path {
	case secret.SecurityPath:
		return !(len(a) > 0 && a[0] == "find-generic-password")
	case LaunchctlPath:
		return !(len(a) > 0 && a[0] == "print")
	case ghBin:
		return len(a) > 4 && a[0] == "api" && a[4] != "GET"
	case tsBin:
		return !tsRead(c)
	}
	s := strings.Join(a, " ")
	return !(strings.HasPrefix(s, "--user is-active ") || strings.HasPrefix(s, "--user show "))
}

// readOnly reports whether c is on the dry-run probe list of section 4.1:
// the Keychain existence query without -w, launchctl print, systemctl
// --user is-active, the gh hook list GET and tailscale status --json and
// serve status --json.
func readOnly(c sysexec.Cmd) bool {
	a := c.Args
	switch c.Path {
	case tsBin:
		return tsRead(c)
	case ghBin:
		return len(a) == 7 && a[0] == "api" && a[4] == "GET" && strings.HasSuffix(strings.SplitN(a[6], "?", 2)[0], "/hooks")
	case secret.SecurityPath:
		return len(a) == 5 && a[0] == "find-generic-password"
	case LaunchctlPath:
		return len(a) == 2 && a[0] == "print"
	}
	return strings.Join(a, " ") == "--user is-active "+UnitName
}

type harness struct {
	t      *testing.T
	home   string
	bin    string
	tmp    string
	now    time.Time
	env    *Env
	sys    *fakeSys
	stdout *bytes.Buffer
	stderr *bytes.Buffer
	// noGH takes gh off the PATH.
	noGH bool
	// tailscale puts tailscale on the PATH; withTailscale sets it.
	tailscale bool
	// leakURL, when set, is a URL that may appear only in the state file
	// and in gh input and output (a smee channel).
	leakURL string
}

// newHarness builds an Env for goos with home under t.TempDir() and fakes
// for every outside effect. The leak scan runs when the test ends.
func newHarness(t *testing.T, goos string) *harness {
	t.Helper()
	root := t.TempDir()
	h := &harness{
		t:      t,
		home:   filepath.Join(root, "home"),
		bin:    filepath.Join(root, "opt", "bin", "gh-run-tap"),
		tmp:    filepath.Join(root, "tmp"),
		now:    testkit.Now,
		stdout: &bytes.Buffer{},
		stderr: &bytes.Buffer{},
	}
	for _, d := range []string{h.home, filepath.Dir(h.bin), h.tmp} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(h.bin, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	h.sys = &fakeSys{t: t, h: h}
	h.sys.gh = newFakeGH(h.sys)
	h.env = &Env{
		Home:     h.home,
		UID:      os.Getuid(),
		GOOS:     goos,
		TempDirs: []string{h.tmp},
		Now:      func() time.Time { return h.now },
		Sleep: func(ctx context.Context, d time.Duration) error {
			h.now = h.now.Add(d)
			return ctx.Err()
		},
		Rand:   &fakeRand{},
		Getenv: func(string) string { return "" },
		Runner: h.sys,
		LookPath: func(name string) (string, error) {
			switch name {
			case "gh-run-tap":
				return h.bin, nil
			case "systemctl":
				return "/usr/bin/systemctl", nil
			case "gh":
				if !h.noGH {
					return ghBin, nil
				}
			case "tailscale":
				if h.tailscale {
					return tsBin, nil
				}
			}
			return "", errors.New("not found")
		},
		Executable: func() (string, error) { return h.bin, nil },
		Probe:      h.probe,
		Stdin:      strings.NewReader(""),
		Stdout:     h.stdout,
		Stderr:     h.stderr,
		Build:      "gh-run-tap dev (abc1234, 2026-12-01)",
		Commands:   []string{"doctor", "mcp", "serve", "setup", "stream", "t3", "uninstall", "version", "wait"},
	}
	t.Cleanup(h.scanLeaks)
	return h
}

func (h *harness) probe(ctx context.Context, sock string) (*hub.Status, error) {
	h.sys.mu.Lock()
	defer h.sys.mu.Unlock()
	if !h.sys.loaded || h.sys.broken {
		return nil, errors.New("dial unix " + sock + ": connect: no such file or directory")
	}
	// The fake daemon has persistence on and found no file to load, and
	// runs with --gh and no subscriptions.
	absent := &hub.PersistStatus{Loaded: hub.LoadedAbsent}
	idle := &hub.ReconcileStatus{State: reconcile.StateIdle}
	if h.sys.gh.hub == nil {
		return &hub.Status{StartedAt: h.sys.startedAt, Rejections: map[string]uint64{}, Persist: absent, Reconcile: idle}, nil
	}
	st := h.sys.gh.hub.Status()
	st.StartedAt = h.sys.startedAt
	if st.Persist == nil {
		st.Persist = absent
	}
	if st.Reconcile == nil {
		st.Reconcile = idle
	}
	return &st, nil
}

// interactive makes stdin a terminal that answers with lines.
func (h *harness) interactive(lines ...string) {
	h.env.StdinTTY = true
	h.env.Stdin = strings.NewReader(strings.Join(lines, "\n") + "\n")
}

func (h *harness) setup(args ...string) int {
	h.t.Helper()
	return Setup(context.Background(), h.env, args)
}

func (h *harness) doctor(args ...string) int {
	h.t.Helper()
	return Doctor(context.Background(), h.env, args)
}

func (h *harness) uninstall(args ...string) int {
	h.t.Helper()
	return Uninstall(context.Background(), h.env, args)
}

func (h *harness) unitPath() string {
	if h.env.GOOS == "darwin" {
		return filepath.Join(h.home, "Library", "LaunchAgents", Label+".plist")
	}
	return filepath.Join(h.home, ".config", "systemd", "user", UnitName)
}

func (h *harness) secretPath() string { return filepath.Join(h.home, ".gh-run-tap", "secret") }

// writeSecretFile stores value as an existing 0600 secret file.
func (h *harness) writeSecretFile(value string) {
	h.t.Helper()
	if err := os.MkdirAll(filepath.Dir(h.secretPath()), 0o700); err != nil {
		h.t.Fatal(err)
	}
	if err := os.WriteFile(h.secretPath(), []byte(value+"\n"), 0o600); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) state() State {
	h.t.Helper()
	st, _, err := readState(filepath.Join(h.home, ".gh-run-tap", "setup.json"), h.env.UID)
	if err != nil {
		h.t.Fatal(err)
	}
	return st
}

// snapshot maps every path under home to its mode, bytes and mtime.
func (h *harness) snapshot() map[string]string {
	h.t.Helper()
	out := map[string]string{}
	filepath.WalkDir(h.home, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			h.t.Fatal(err)
		}
		fi, err := os.Lstat(p)
		if err != nil {
			h.t.Fatal(err)
		}
		v := fi.Mode().String() + " " + fi.ModTime().Format(time.RFC3339Nano)
		if fi.Mode().IsRegular() {
			b, _ := os.ReadFile(p)
			v += " " + string(b)
		}
		out[p] = v
		return nil
	})
	return out
}

// scanLeaks is B3: the secret appears only on the stdin of security -i,
// the stdout of security find-generic-password -w and the stdin of gh api
// --method POST <target>/hooks --input -. It is in no argv, no
// environment, no other command input or output, nothing setup, doctor
// or uninstall printed, and no file but the secret file. A smee URL in
// leakURL appears in no argv and nothing printed, and in no file but the
// state file.
func (h *harness) scanLeaks() {
	t := h.t
	for _, s := range []string{generated, testkit.Secret} {
		in := func(b []byte) bool { return bytes.Contains(b, []byte(s)) }
		for _, c := range h.sys.calls() {
			if strings.Contains(c.cmd.Path, s) {
				t.Errorf("B3: secret in the path of %s", c)
			}
			for _, a := range c.cmd.Args {
				if strings.Contains(a, s) {
					t.Errorf("B3: secret in the argv of %s", c)
				}
			}
			for _, e := range c.cmd.Env {
				if strings.Contains(e, s) {
					t.Errorf("B3: secret in the environment of %s", c)
				}
			}
			keychainIn := c.cmd.Path == secret.SecurityPath && len(c.cmd.Args) == 1 && c.cmd.Args[0] == "-i"
			ghIn := c.cmd.Path == ghBin && len(c.cmd.Args) == 9 && c.cmd.Args[4] == "POST" &&
				strings.HasSuffix(c.cmd.Args[6], "/hooks") && c.cmd.Args[7] == "--input" && c.cmd.Args[8] == "-"
			if in(c.cmd.Stdin) && !keychainIn && !ghIn {
				t.Errorf("B3: secret on the stdin of %s", c)
			}
			keychainOut := c.cmd.Path == secret.SecurityPath && len(c.cmd.Args) > 0 && c.cmd.Args[len(c.cmd.Args)-1] == "-w"
			if in(c.res.Stdout) && !keychainOut {
				t.Errorf("B3: secret on the stdout of %s", c)
			}
			if in(c.res.Stderr) {
				t.Errorf("B3: secret on the stderr of %s", c)
			}
		}
		if in(h.stdout.Bytes()) {
			t.Errorf("B3: secret on stdout:\n%s", h.stdout)
		}
		if in(h.stderr.Bytes()) {
			t.Errorf("B3: secret on stderr:\n%s", h.stderr)
		}
		filepath.WalkDir(h.home, func(p string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || p == h.secretPath() {
				return nil
			}
			if b, err := os.ReadFile(p); err == nil && in(b) {
				t.Errorf("B3: secret in %s", p)
			}
			return nil
		})
	}
	if u := h.leakURL; u != "" {
		in := func(b []byte) bool { return bytes.Contains(b, []byte(u)) }
		for _, c := range h.sys.calls() {
			if strings.Contains(strings.Join(c.cmd.Args, " "), u) {
				t.Errorf("smee URL in the argv of %s", c)
			}
		}
		if in(h.stdout.Bytes()) || in(h.stderr.Bytes()) {
			t.Errorf("smee URL printed:\n%s\n%s", h.stdout, h.stderr)
		}
		filepath.WalkDir(h.home, func(p string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || p == filepath.Join(h.home, ".gh-run-tap", "setup.json") {
				return nil
			}
			if b, err := os.ReadFile(p); err == nil && in(b) {
				t.Errorf("smee URL in %s", p)
			}
			return nil
		})
	}
}
