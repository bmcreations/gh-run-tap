package sysexec

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"syscall"
	"time"
)

// LookPath finds an executable on PATH.
func LookPath(name string) (string, error) { return exec.LookPath(name) }

// RunGroup runs c as the leader of its own process group with its stdout
// and stderr discarded, and returns its exit code. When ctx ends the group
// gets SIGTERM, then SIGKILL after grace, so a grandchild does not outlive
// the run. The error is ctx.Err() when ctx ended, or the start failure;
// a non-zero exit is not an error.
func RunGroup(ctx context.Context, c Cmd, grace time.Duration) (int, error) {
	cmd := exec.CommandContext(ctx, c.Path, c.Args...)
	env := c.Env
	if env == nil {
		env = os.Environ()
	}
	cmd.Env = Environ(env)
	cmd.Stdin = bytes.NewReader(c.Stdin)
	cmd.Stdout, cmd.Stderr = nil, nil
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM) }
	cmd.WaitDelay = grace
	err := cmd.Run()
	if cmd.Process != nil && ctx.Err() != nil {
		// WaitDelay's SIGKILL reaches only the leader.
		syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	if ctx.Err() != nil {
		return -1, ctx.Err()
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode(), nil
	}
	if err != nil {
		return -1, err
	}
	return 0, nil
}
