package onboard

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/sysexec"
)

// LaunchctlPath is macOS's service manager tool.
const LaunchctlPath = "/bin/launchctl"

// ErrNoUserManager means systemctl --user could not reach a user service
// manager (slice 3 spec section 4.4, Linux without a login session).
var ErrNoUserManager = errors.New("systemctl --user failed: no user service manager; run setup with --no-service and start gh-run-tap serve yourself")

// manager drives one service manager. Every command has a fixed argv.
type manager struct {
	env  *Env
	kind string
	path string // the unit file
	tool string // launchctl or systemctl
}

func newManager(e *Env) (*manager, error) {
	switch e.GOOS {
	case "darwin":
		return &manager{env: e, kind: kindLaunchd, tool: LaunchctlPath,
			path: filepath.Join(e.Home, "Library", "LaunchAgents", Label+".plist")}, nil
	case "linux":
		tool, err := e.LookPath("systemctl")
		if err != nil {
			tool = "systemctl"
		}
		return &manager{env: e, kind: kindSystemd, tool: tool,
			path: filepath.Join(e.Home, ".config", "systemd", "user", UnitName)}, nil
	}
	return nil, fmt.Errorf("%s is not supported; gh-run-tap setup runs on macOS and Linux", e.GOOS)
}

func (m *manager) render(u UnitSpec) ([]byte, error) {
	if m.kind == kindLaunchd {
		return RenderPlist(u)
	}
	return RenderSystemd(u)
}

func (m *manager) domain() string  { return "gui/" + strconv.Itoa(m.env.UID) }
func (m *manager) service() string { return m.domain() + "/" + Label }

func (m *manager) cmd(args ...string) sysexec.Cmd { return sysexec.Cmd{Path: m.tool, Args: args} }

func (m *manager) user(args ...string) sysexec.Cmd {
	return m.cmd(append([]string{"--user"}, args...)...)
}

// probeCmd is the read-only "is it loaded" query of section 4.4.
func (m *manager) probeCmd() sysexec.Cmd {
	if m.kind == kindLaunchd {
		return m.cmd("print", m.service())
	}
	return m.user("is-active", UnitName)
}

func (m *manager) startCmds() []sysexec.Cmd {
	if m.kind == kindLaunchd {
		return []sysexec.Cmd{m.cmd("bootstrap", m.domain(), m.path)}
	}
	return []sysexec.Cmd{m.user("daemon-reload"), m.user("enable", "--now", UnitName)}
}

func (m *manager) stopCmds() []sysexec.Cmd {
	if m.kind == kindLaunchd {
		return []sysexec.Cmd{m.cmd("bootout", m.service())}
	}
	return []sysexec.Cmd{m.user("disable", "--now", UnitName)}
}

// afterRemoveCmds run once the unit file is gone, so systemd forgets it.
func (m *manager) afterRemoveCmds() []sysexec.Cmd {
	if m.kind == kindLaunchd {
		return nil
	}
	return []sysexec.Cmd{m.user("daemon-reload")}
}

// toolError names the failed command and its exit status. Neither tool's
// output can hold the secret, so a short stderr is included.
func toolError(c sysexec.Cmd, res sysexec.Result, err error) error {
	name := filepath.Base(c.Path) + " " + strings.Join(c.Args, " ")
	if err != nil {
		return fmt.Errorf("%s: %v", name, err)
	}
	msg := strings.TrimSpace(string(res.Stderr))
	if len(msg) > 200 {
		msg = msg[:200]
	}
	if msg != "" {
		return fmt.Errorf("%s exited with status %d: %s", name, res.ExitCode, msg)
	}
	return fmt.Errorf("%s exited with status %d", name, res.ExitCode)
}

// systemctl is-active: 0 active; 3 inactive or failed; 4 no such unit.
// Anything else, or a failure to run, means no user manager answered.
func (m *manager) loaded(ctx context.Context) (bool, error) {
	return m.loadedWithin(ctx, ToolTimeout)
}

func (m *manager) loadedWithin(ctx context.Context, d time.Duration) (bool, error) {
	c := m.probeCmd()
	res, err := m.env.runWithin(ctx, c, d)
	if m.kind == kindLaunchd {
		if err != nil {
			return false, toolError(c, res, err)
		}
		return res.ExitCode == 0, nil
	}
	if err != nil {
		return false, fmt.Errorf("%w (%v)", ErrNoUserManager, err)
	}
	switch res.ExitCode {
	case 0:
		return true, nil
	case 3, 4:
		return false, nil
	}
	return false, ErrNoUserManager
}

// busFailure matches systemctl's output when it cannot reach a user
// manager: no D-Bus session, no XDG_RUNTIME_DIR, no login session.
var busFailure = regexp.MustCompile(`(?i)failed to connect to bus|no medium found|xdg_runtime_dir|dbus_session_bus_address|d-bus`)

func (m *manager) runAll(ctx context.Context, cmds []sysexec.Cmd) error {
	for _, c := range cmds {
		res, err := m.env.run(ctx, c)
		if err != nil || res.ExitCode != 0 {
			terr := toolError(c, res, err)
			// The --no-service hint fits only when no user manager
			// answered; a unit that fails to start needs its own fix.
			if m.kind == kindSystemd && (err != nil || busFailure.Match(res.Stderr) || busFailure.Match(res.Stdout)) {
				terr = fmt.Errorf("%w\n%v", terr, ErrNoUserManager)
			}
			return terr
		}
	}
	return nil
}

// unload stops the unit and, on systemd, disables it, whatever state it
// is in: a unit in a restart loop or stopped after a failure is not
// active but is still enabled. On systemd a unit that is not loaded
// counts as unloaded.
func (m *manager) unload(ctx context.Context) error {
	if m.kind == kindLaunchd {
		return m.runAll(ctx, m.stopCmds())
	}
	for _, c := range m.stopCmds() {
		res, err := m.env.run(ctx, c)
		if err == nil && (res.ExitCode == 0 || notLoaded(res)) {
			continue
		}
		return m.runAll(ctx, []sysexec.Cmd{c})
	}
	return nil
}

// notLoaded is systemctl's answer for a unit it does not know: exit 5,
// or a message saying so.
func notLoaded(res sysexec.Result) bool {
	if res.ExitCode == 5 {
		return true
	}
	msg := strings.ToLower(string(res.Stderr))
	return strings.Contains(msg, "not loaded") || strings.Contains(msg, "does not exist")
}

func (m *manager) start(ctx context.Context) error { return m.runAll(ctx, m.startCmds()) }

// stop unloads the unit and, for launchd, waits until print no longer
// finds it, since a bootstrap right after a bootout can fail while the
// old job is still being torn down.
func (m *manager) stop(ctx context.Context) error {
	if err := m.runAll(ctx, m.stopCmds()); err != nil {
		return err
	}
	if m.kind != kindLaunchd || m.waitUnlisted(ctx) {
		return nil
	}
	return fmt.Errorf("launchctl still lists %s %v after bootout", Label, ReadyTimeout)
}

// waitUnlisted polls launchctl print every ReadyPoll until it no longer
// finds the unit, at most ReadyProbes times and ReadyTimeout in all,
// prints included. A print that fails counts as still listed. A signal
// does not cut the wait short. It reports whether the unit went away.
func (m *manager) waitUnlisted(ctx context.Context) bool {
	deadline := m.env.Now().Add(ReadyTimeout)
	for i := 0; i < ReadyProbes; i++ {
		left := deadline.Sub(m.env.Now())
		if left <= 0 {
			break
		}
		if i > 0 {
			if err := m.env.Sleep(context.WithoutCancel(ctx), min(ReadyPoll, left)); err != nil {
				return false
			}
			if left = deadline.Sub(m.env.Now()); left <= 0 {
				break
			}
		}
		if on, err := m.loadedWithin(ctx, left); err == nil && !on {
			return true
		}
	}
	return false
}

func (m *manager) afterRemove(ctx context.Context) error {
	return m.runAll(ctx, m.afterRemoveCmds())
}

// svcStatus is what doctor's D5 reports.
type svcStatus struct {
	loaded   bool
	enabled  bool   // systemd: the unit file is enabled
	state    string // systemd: ActiveState, e.g. failed or activating
	lastExit string // "" when unknown
}

var launchdLastExit = regexp.MustCompile(`(?m)^\s*last exit code = (.+)$`)

// status reads whether the unit is loaded and its last exit status. All
// queries are read-only.
func (m *manager) status(ctx context.Context) (svcStatus, error) {
	if m.kind == kindLaunchd {
		c := m.probeCmd()
		res, err := m.env.run(ctx, c)
		if err != nil {
			return svcStatus{}, toolError(c, res, err)
		}
		if res.ExitCode != 0 {
			return svcStatus{}, nil
		}
		st := svcStatus{loaded: true}
		if mm := launchdLastExit.FindSubmatch(res.Stdout); mm != nil {
			st.lastExit = strings.TrimSpace(string(mm[1]))
		}
		return st, nil
	}
	c := m.user("show", UnitName, "--property=LoadState,ActiveState,UnitFileState,ExecMainStatus")
	res, err := m.env.run(ctx, c)
	if err != nil || res.ExitCode != 0 {
		return svcStatus{}, ErrNoUserManager
	}
	props := map[string]string{}
	for _, line := range bytes.Split(res.Stdout, []byte("\n")) {
		k, v, ok := strings.Cut(strings.TrimSpace(string(line)), "=")
		if ok {
			props[k] = v
		}
	}
	return svcStatus{
		loaded:   props["ActiveState"] == "active",
		enabled:  strings.HasPrefix(props["UnitFileState"], "enabled"),
		state:    props["ActiveState"],
		lastExit: props["ExecMainStatus"],
	}, nil
}

// describe prints a command as an argv list for --dry-run.
func describe(c sysexec.Cmd) string {
	q := make([]string, 0, len(c.Args)+1)
	q = append(q, strconv.Quote(c.Path))
	for _, a := range c.Args {
		q = append(q, strconv.Quote(a))
	}
	return "[" + strings.Join(q, ", ") + "]"
}
