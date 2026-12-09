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
// environment. Either way the child never gets SecretEnv.
type Cmd struct {
	Path  string
	Args  []string
	Stdin []byte
	Env   []string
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

// Exec runs programs with os/exec, with no shell. The context bounds the
// run: when it ends the child gets SIGTERM, then SIGKILL after WaitDelay,
// and Run returns ctx.Err().
type Exec struct{}

// Run implements Runner.
func (Exec) Run(ctx context.Context, c Cmd) (Result, error) {
	cmd := exec.CommandContext(ctx, c.Path, c.Args...)
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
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
	err := cmd.Run()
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
