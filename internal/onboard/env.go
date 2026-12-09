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
	"os"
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
	// ReadyPoll, ReadyProbes and ReadyTimeout are the readiness wait
	// after a start: a probe every 250 ms, at most 40 probes, and 10 s in
	// all however long each probe takes. The launchd stop poll uses the
	// same bound.
	ReadyPoll    = 250 * time.Millisecond
	ReadyProbes  = 40
	ReadyTimeout = 10 * time.Second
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
	// TempDirs are temporary directories: os.TempDir(), /tmp and
	// /var/tmp on a real machine. A binary under any of them is refused
	// as a service target.
	TempDirs []string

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
func (e *Env) dir() string { return filepath.Join(e.Home, ".gh-run-tap") }

// tilde shows a path under the home directory as ~/..., for messages.
func (e *Env) tilde(p string) string {
	if rel, err := filepath.Rel(e.Home, p); err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, "../") {
		return "~/" + rel
	}
	return p
}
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
	return e.runWithin(ctx, c, ToolTimeout)
}

// runWithin is run with a shorter bound than ToolTimeout, for polls that
// share one overall deadline.
func (e *Env) runWithin(ctx context.Context, c sysexec.Cmd, d time.Duration) (sysexec.Result, error) {
	d = min(d, ToolTimeout)
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), d)
	defer cancel()
	res, err := e.Runner.Run(ctx, c)
	if errors.Is(err, context.DeadlineExceeded) {
		return res, fmt.Errorf("%s did not finish within %v", filepath.Base(c.Path), d)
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

// DefaultTempDirs are the directories go run, go test and tmp cleaners
// use; setup refuses a binary under any of them.
func DefaultTempDirs() []string { return []string{os.TempDir(), "/tmp", "/var/tmp"} }

// prompter asks yes/no questions on stderr and reads answers from stdin.
// A cancelled ctx (SIGINT, SIGTERM) ends a prompt at once as No, even
// while the read is blocked: the read runs in a goroutine, and a line
// that arrives after the signal is ignored.
type prompter struct {
	ctx context.Context
	r   *bufio.Reader
	out io.Writer
	// pending carries the result of a read still in flight.
	pending chan lineResult
}

type lineResult struct {
	line string
	err  error
}

func newPrompter(ctx context.Context, e *Env) *prompter {
	return &prompter{ctx: ctx, r: newLineReader(e.Stdin), out: e.Stderr}
}

// readLine reads one line, or returns ctx's error once ctx is done. After
// a cancel it never starts another read, so the abandoned read cannot
// race a new one on the same reader.
func (p *prompter) readLine() (string, error) {
	if err := p.ctx.Err(); err != nil {
		return "", err
	}
	if p.pending == nil {
		ch := make(chan lineResult, 1)
		go func() {
			l, err := p.r.ReadString('\n')
			ch <- lineResult{l, err}
		}()
		p.pending = ch
	}
	select {
	case r := <-p.pending:
		p.pending = nil
		// select picks at random when both are ready, and an Enter
		// right after Ctrl-C must not count as an answer.
		if err := p.ctx.Err(); err != nil {
			return "", err
		}
		return r.line, r.err
	case <-p.ctx.Done():
		return "", p.ctx.Err()
	}
}

// Attempts is how many unreadable answers a prompt takes before it counts
// as No (slice 3 spec section 10).
const Attempts = 3

// ask returns the answer to question. An empty answer takes def. An
// answer that is neither yes nor no is asked again, three attempts in
// all, then counts as No; so do end of input and a cancelled ctx. A
// caller checks ctx after ask before acting on the answer.
func (p *prompter) ask(question string, def bool) bool {
	hint := "[y/N]"
	if def {
		hint = "[Y/n]"
	}
	for i := 0; i < Attempts; i++ {
		fmt.Fprintf(p.out, "%s %s ", question, hint)
		line, err := p.readLine()
		if p.ctx.Err() != nil {
			fmt.Fprintln(p.out)
			return false
		}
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

// line asks question and returns the trimmed answer. ok is false at end of
// input and after a cancel; callers check ctx.Err() after it.
func (p *prompter) line(question string) (answer string, ok bool) {
	fmt.Fprintf(p.out, "%s ", question)
	l, err := p.readLine()
	if p.ctx.Err() != nil || (err != nil && l == "") {
		fmt.Fprintln(p.out)
		return "", false
	}
	return strings.TrimSpace(l), true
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
