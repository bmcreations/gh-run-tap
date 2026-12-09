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
	c := m.probeCmd()
	res, err := m.env.run(ctx, c)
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

func (m *manager) runAll(ctx context.Context, cmds []sysexec.Cmd) error {
	for _, c := range cmds {
		res, err := m.env.run(ctx, c)
		if err != nil || res.ExitCode != 0 {
			err = toolError(c, res, err)
			if m.kind == kindSystemd {
				err = fmt.Errorf("%w\n%v", err, ErrNoUserManager)
			}
			return err
		}
	}
	return nil
}

func (m *manager) start(ctx context.Context) error { return m.runAll(ctx, m.startCmds()) }

// stop unloads the unit and, for launchd, waits until print no longer
// finds it, since a bootstrap right after a bootout can fail while the
// old job is still being torn down.
func (m *manager) stop(ctx context.Context) error {
	if err := m.runAll(ctx, m.stopCmds()); err != nil {
		return err
	}
	if m.kind != kindLaunchd {
		return nil
	}
	for i := 0; i < ReadyProbes; i++ {
		if on, err := m.loaded(ctx); err == nil && !on {
			return nil
		}
		if err := m.env.Sleep(context.WithoutCancel(ctx), ReadyPoll); err != nil {
			return err
		}
	}
	return fmt.Errorf("launchctl still lists %s after bootout", Label)
}

func (m *manager) afterRemove(ctx context.Context) error {
	return m.runAll(ctx, m.afterRemoveCmds())
}

// svcStatus is what doctor's D5 reports.
type svcStatus struct {
	loaded   bool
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
	c := m.user("show", UnitName, "--property=LoadState,ActiveState,ExecMainStatus")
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
	return svcStatus{loaded: props["ActiveState"] == "active", lastExit: props["ExecMainStatus"]}, nil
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
