// Package onboard holds gh-run-tap setup, doctor and uninstall (slice 3
// spec sections 4 and 5). Everything outside the process comes in through
// Env: the home directory, uid, OS, clock, random source, the program
// runner and the socket probe. Tests pass fakes for all of them, so no
// test writes a Keychain item, loads a service or touches the real home.
package onboard

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/secret"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
	"github.com/bmcreations/gh-run-tap/internal/tapsock"
)

// Exit codes (slice 3 spec section 7).
const (
	ExitOK      = 0
	ExitFailed  = 1
	ExitUsage   = 2
	ExitSIGINT  = 130
	ExitSIGTERM = 143
)

// Timeouts and polls from slice 3 spec section 10.
const (
	// ToolTimeout bounds each launchctl, systemctl and security run.
	ToolTimeout = 10 * time.Second
	// ReadyPoll and ReadyProbes are the readiness wait after a start:
	// every 250 ms, at most 40 probes, so 10 s.
	ReadyPoll   = 250 * time.Millisecond
	ReadyProbes = 40
	// ProbeTimeout is doctor's socket probe (D6).
	ProbeTimeout = 2 * time.Second
	// LogTailLines is how much of serve.log a failed start prints.
	LogTailLines = 20
)

// Env is everything setup, doctor and uninstall take from the machine.
type Env struct {
	Home string
	UID  int
	GOOS string
	// TempDir is the system temporary directory; a binary under it is
	// refused as a service target.
	TempDir string

	Now    func() time.Time
	Sleep  func(ctx context.Context, d time.Duration) error
	Rand   io.Reader
	Getenv func(string) string
	Runner sysexec.Runner
	// LookPath finds a program on PATH.
	LookPath func(name string) (string, error)
	// Executable is the running binary's path (os.Executable).
	Executable func() (string, error)
	// Probe asks the daemon on sock for its status.
	Probe func(ctx context.Context, sock string) (*hub.Status, error)

	Stdin io.Reader
	// StdinTTY reports whether stdin is a terminal. Prompts need one.
	StdinTTY bool
	Stdout   io.Writer
	Stderr   io.Writer

	// Build is the one line `gh-run-tap version` prints.
	Build string
	// Commands is the binary's command table, which D2 reads.
	Commands []string
}

// Paths under Env.Home.
func (e *Env) dir() string           { return filepath.Join(e.Home, ".gh-run-tap") }
func (e *Env) statePath() string     { return filepath.Join(e.dir(), "setup.json") }
func (e *Env) lockPath() string      { return filepath.Join(e.dir(), "setup.lock") }
func (e *Env) logPath() string       { return filepath.Join(e.dir(), "serve.log") }
func (e *Env) secretPath() string    { return secret.DefaultFile(e.Home) }
func (e *Env) defaultSocket() string { return filepath.Join(e.dir(), "tap.sock") }

func (e *Env) keychain() secret.Keychain {
	return secret.Keychain{Runner: e.Runner, GOOS: e.GOOS, Timeout: ToolTimeout}
}

func (e *Env) secretFile() secret.File { return secret.File{Path: e.secretPath(), UID: e.UID} }

// storedSecret loads the secret the way the installed daemon will: from
// the Keychain, then the file. The environment variable is left out,
// since a service never inherits this shell's environment.
func (e *Env) storedSecret() (string, error) {
	noEnv := func(string) string { return "" }
	return secret.Load(noEnv, e.keychain().Lookup, e.secretFile().Lookup)
}

// run runs one program with ToolTimeout. The timeout hangs off a context
// that a signal does not cancel, so a rollback after SIGINT still runs.
func (e *Env) run(ctx context.Context, c sysexec.Cmd) (sysexec.Result, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ToolTimeout)
	defer cancel()
	res, err := e.Runner.Run(ctx, c)
	if errors.Is(err, context.DeadlineExceeded) {
		return res, fmt.Errorf("%s did not finish within %v", filepath.Base(c.Path), ToolTimeout)
	}
	return res, err
}

func (e *Env) logf(format string, a ...any) { fmt.Fprintf(e.Stderr, format+"\n", a...) }

// DefaultProbe dials the daemon with the Slice 1 tapsock client, reads its
// hello and asks for status.
func DefaultProbe(ctx context.Context, sock string) (*hub.Status, error) {
	c, err := tapsock.Dial(ctx, sock)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	r, err := c.Do(ctx, tapsock.Request{Op: "status"}, nil)
	if err != nil {
		return nil, err
	}
	if r.Type != tapsock.TypeStatus || r.Status == nil {
		return nil, errors.New("the daemon sent no status")
	}
	return r.Status, nil
}

// SleepCtx waits d or until ctx ends.
func SleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// prompter asks yes/no questions on stderr and reads answers from stdin.
type prompter struct {
	r   *bufio.Reader
	out io.Writer
}

// Attempts is how many unreadable answers a prompt takes before it counts
// as No (slice 3 spec section 10).
const Attempts = 3

// ask returns the answer to question. An empty answer takes def. An
// answer that is neither yes nor no is asked again, three attempts in
// all, then counts as No; so does end of input.
func (p *prompter) ask(question string, def bool) bool {
	hint := "[y/N]"
	if def {
		hint = "[Y/n]"
	}
	for i := 0; i < Attempts; i++ {
		fmt.Fprintf(p.out, "%s %s ", question, hint)
		line, err := p.r.ReadString('\n')
		if err != nil && line == "" {
			fmt.Fprintln(p.out)
			return false
		}
		switch strings.ToLower(strings.TrimSpace(line)) {
		case "":
			return def
		case "y", "yes":
			return true
		case "n", "no":
			return false
		}
		if err != nil {
			fmt.Fprintln(p.out)
			return false
		}
		fmt.Fprintln(p.out, "answer y or n")
	}
	return false
}

// interrupted returns the exit code for a cancelled ctx: the cause
// carries the signal when the caller set one, else 130.
func interrupted(ctx context.Context) int {
	if errors.Is(context.Cause(ctx), ErrSIGTERM) {
		return ExitSIGTERM
	}
	return ExitSIGINT
}

// ErrSIGTERM is the cancel cause a SIGTERM sets, so the command exits 143.
var ErrSIGTERM = errors.New("terminated")
