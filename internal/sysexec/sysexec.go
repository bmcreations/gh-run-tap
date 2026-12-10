// Package sysexec is the one place gh-run-tap runs other programs
// (slice 3 spec section 9.1). Callers take a Runner so tests can record
// every call and replay scripted replies instead of running anything.
package sysexec

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"
)

// SecretEnv is the variable a child process never inherits (slice 3 spec
// section 8). It matches secret.EnvVar; sysexec does not import secret.
const SecretEnv = "GH_RUN_TAP_SECRET"

// WaitDelay is the grace a child gets between SIGTERM and SIGKILL once its
// context ends, and then how long Run waits for its pipes to close.
const WaitDelay = 2 * time.Second

// Cmd is one program run: an absolute path, its arguments, the bytes for
// its stdin, and its environment. A nil Env means this process's
// environment. Either way the child never gets SecretEnv. MaxStdout, when
// positive, bounds what Run keeps of stdout: it keeps MaxStdout+1 bytes,
// so a caller can tell output that fit from output that did not, and
// drains the rest. It bounds stderr the same way.
type Cmd struct {
	Path      string
	Args      []string
	Stdin     []byte
	Env       []string
	MaxStdout int
}

// Result is what a program that ran left behind. ExitCode is its exit
// status, which is non-zero without Run returning an error.
type Result struct {
	Stdout   []byte
	Stderr   []byte
	ExitCode int
}

// Runner runs a Cmd. It returns an error only when the program could not
// start or did not finish: a non-zero exit is a Result.
type Runner interface {
	Run(ctx context.Context, c Cmd) (Result, error)
}

// Exec runs programs with os/exec, with no shell. Each child leads its own
// process group, so a Ctrl-C at the terminal reaches only this process,
// which decides what happens to a call in flight. The context bounds the
// run: when it ends the group gets SIGTERM, then SIGKILL after WaitDelay,
// and Run returns ctx.Err().
type Exec struct{}

// Run implements Runner.
func (Exec) Run(ctx context.Context, c Cmd) (Result, error) {
	cmd := exec.CommandContext(ctx, c.Path, c.Args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM) }
	cmd.WaitDelay = WaitDelay
	env := c.Env
	if env == nil {
		env = os.Environ()
	}
	cmd.Env = Environ(env)
	if c.Stdin != nil {
		cmd.Stdin = bytes.NewReader(c.Stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if c.MaxStdout > 0 {
		cmd.Stdout = &capped{buf: &stdout, n: c.MaxStdout + 1}
		cmd.Stderr = &capped{buf: &stderr, n: c.MaxStdout + 1}
	}
	err := cmd.Run()
	if cmd.Process != nil && ctx.Err() != nil {
		// WaitDelay's SIGKILL reaches only the leader.
		syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	res := Result{Stdout: stdout.Bytes(), Stderr: stderr.Bytes()}
	if ctx.Err() != nil {
		return res, ctx.Err()
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		res.ExitCode = ee.ExitCode()
		return res, nil
	}
	return res, err
}

// capped keeps the first n bytes written to it and drops the rest, while
// reporting every write as complete so the child never blocks on a full
// pipe.
type capped struct {
	buf *bytes.Buffer
	n   int
}

func (c *capped) Write(p []byte) (int, error) {
	if room := c.n - c.buf.Len(); room > 0 {
		c.buf.Write(p[:min(len(p), room)])
	}
	return len(p), nil
}

// Environ returns env without SecretEnv.
func Environ(env []string) []string {
	out := make([]string, 0, len(env))
	for _, kv := range env {
		if !strings.HasPrefix(kv, SecretEnv+"=") {
			out = append(out, kv)
		}
	}
	return out
}
