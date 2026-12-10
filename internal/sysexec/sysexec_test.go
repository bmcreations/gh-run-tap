package sysexec_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/sysexec"
)

// childEnv makes a re-exec of this test binary act as a small program, so
// the tests run nothing but themselves.
const childEnv = "SYSEXEC_TEST_CHILD"

func TestMain(m *testing.M) {
	switch os.Getenv(childEnv) {
	case "":
		os.Exit(m.Run())
	case "echo":
		// Copy stdin to stdout, the environment to stderr, exit 7.
		b, _ := io.ReadAll(os.Stdin)
		os.Stdout.Write(b)
		os.Stderr.WriteString(strings.Join(os.Environ(), "\n"))
		os.Exit(7)
	case "noisy":
		// Write 100 000 bytes to stderr, exit 0.
		os.Stderr.WriteString(strings.Repeat("e", 100_000))
		os.Exit(0)
	case "sleep":
		time.Sleep(time.Minute)
		os.Exit(0)
	case "pgrp":
		// Print this process's group and its parent's.
		ppg, _ := syscall.Getpgid(os.Getppid())
		fmt.Printf("%d %d", syscall.Getpgrp(), ppg)
		os.Exit(0)
	case "family":
		// Start a sleeping grandchild, print its pid, then sleep.
		exe, _ := os.Executable()
		gc := exec.Command(exe)
		gc.Env = append(os.Environ(), childEnv+"=sleep")
		if err := gc.Start(); err != nil {
			os.Exit(3)
		}
		fmt.Print(gc.Process.Pid)
		time.Sleep(time.Minute)
		os.Exit(0)
	case "stubborn":
		// Ignore SIGTERM, so only the SIGKILL after the grace ends it.
		signal.Ignore(syscall.SIGTERM)
		time.Sleep(time.Minute)
		os.Exit(0)
	}
}

func self(t *testing.T) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return exe
}

func TestRunPassesStdinAndExitCode(t *testing.T) {
	res, err := sysexec.Exec{}.Run(context.Background(), sysexec.Cmd{
		Path:  self(t),
		Stdin: []byte("hello"),
		Env:   []string{childEnv + "=echo"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if string(res.Stdout) != "hello" || res.ExitCode != 7 {
		t.Fatalf("Run = %q, exit %d; want %q, exit 7", res.Stdout, res.ExitCode, "hello")
	}
}

// MaxStdout keeps one byte past the cap, so the caller sees the overflow,
// and the child still runs to its exit.
func TestRunCapsStdout(t *testing.T) {
	in := []byte(strings.Repeat("x", 100_000))
	res, err := sysexec.Exec{}.Run(context.Background(), sysexec.Cmd{
		Path:      self(t),
		Stdin:     in,
		Env:       []string{childEnv + "=echo"},
		MaxStdout: 1000,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Stdout) != 1001 || res.ExitCode != 7 {
		t.Fatalf("kept %d bytes, exit %d; want 1001, exit 7", len(res.Stdout), res.ExitCode)
	}
}

// MaxStdout bounds stderr the same way.
func TestRunCapsStderr(t *testing.T) {
	res, err := sysexec.Exec{}.Run(context.Background(), sysexec.Cmd{
		Path:      self(t),
		Env:       []string{childEnv + "=noisy"},
		MaxStdout: 1000,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Stderr) != 1001 || res.ExitCode != 0 {
		t.Fatalf("kept %d bytes of stderr, exit %d; want 1001, exit 0", len(res.Stderr), res.ExitCode)
	}
}

// The child never inherits the webhook secret variable (slice 3 spec
// section 8).
func TestRunDropsSecretFromInheritedEnv(t *testing.T) {
	t.Setenv(sysexec.SecretEnv, "not-a-real-secret-but-must-not-pass")
	t.Setenv(childEnv, "echo")
	res, err := sysexec.Exec{}.Run(context.Background(), sysexec.Cmd{Path: self(t)})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(res.Stderr), sysexec.SecretEnv) {
		t.Fatal("child environment holds " + sysexec.SecretEnv)
	}
	if !strings.Contains(string(res.Stderr), childEnv+"=echo") {
		t.Fatal("child did not inherit the rest of the environment")
	}
}

// A caller-supplied environment loses the secret variable too.
func TestRunDropsSecretFromCallerEnv(t *testing.T) {
	res, err := sysexec.Exec{}.Run(context.Background(), sysexec.Cmd{
		Path: self(t),
		Env:  []string{childEnv + "=echo", sysexec.SecretEnv + "=not-a-real-secret-but-must-not-pass"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(res.Stderr), sysexec.SecretEnv) {
		t.Fatal("child environment holds " + sysexec.SecretEnv)
	}
	if !strings.Contains(string(res.Stderr), childEnv+"=echo") {
		t.Fatal("child did not get the rest of the environment")
	}
}

func TestRunKillsAtDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := sysexec.Exec{}.Run(ctx, sysexec.Cmd{Path: self(t), Env: []string{childEnv + "=sleep"}})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Run err = %v; want DeadlineExceeded", err)
	}
	if d := time.Since(start); d > 200*time.Millisecond+sysexec.WaitDelay+time.Second {
		t.Fatalf("Run took %v after the deadline", d)
	}
}

// A child that ignores SIGTERM is killed once the grace runs out.
func TestRunKillsAfterGrace(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start := time.Now()
	_, err := sysexec.Exec{}.Run(ctx, sysexec.Cmd{Path: self(t), Env: []string{childEnv + "=stubborn"}})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Run err = %v; want DeadlineExceeded", err)
	}
	d := time.Since(start)
	if d < time.Second+sysexec.WaitDelay-200*time.Millisecond {
		t.Fatalf("Run returned after %v, before the SIGTERM grace ran out", d)
	}
	if d > time.Second+sysexec.WaitDelay+3*time.Second {
		t.Fatalf("Run took %v; the child was not killed after the grace", d)
	}
}

// The child leads its own process group, so a terminal Ctrl-C sent to the
// foreground group reaches gh-run-tap and not a gh call in flight.
func TestRunOwnProcessGroup(t *testing.T) {
	res, err := sysexec.Exec{}.Run(context.Background(), sysexec.Cmd{Path: self(t), Env: []string{childEnv + "=pgrp"}})
	if err != nil {
		t.Fatal(err)
	}
	var child, parent int
	if _, err := fmt.Sscanf(string(res.Stdout), "%d %d", &child, &parent); err != nil {
		t.Fatalf("child printed %q: %v", res.Stdout, err)
	}
	if parent != syscall.Getpgrp() {
		t.Fatalf("child saw parent group %d; this process is in %d", parent, syscall.Getpgrp())
	}
	if child == parent {
		t.Fatalf("child is in its parent's process group %d", child)
	}
}

// A timeout ends the child's whole group, so nothing the child started
// outlives the run.
func TestRunTimeoutKillsGroup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	start := time.Now()
	res, err := sysexec.Exec{}.Run(ctx, sysexec.Cmd{Path: self(t), Env: []string{childEnv + "=family"}})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Run error = %v", err)
	}
	if d := time.Since(start); d >= sysexec.WaitDelay {
		t.Errorf("Run took %v, past the SIGTERM grace", d)
	}
	var gpid int
	if _, err := fmt.Sscanf(string(res.Stdout), "%d", &gpid); err != nil || gpid <= 0 {
		t.Fatalf("child printed %q: %v", res.Stdout, err)
	}
	t.Cleanup(func() { syscall.Kill(gpid, syscall.SIGKILL) })
	deadline := time.Now().Add(3 * time.Second)
	for syscall.Kill(gpid, 0) != syscall.ESRCH {
		if time.Now().After(deadline) {
			t.Fatalf("grandchild %d outlived the timeout", gpid)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestRunMissingProgram(t *testing.T) {
	_, err := sysexec.Exec{}.Run(context.Background(), sysexec.Cmd{Path: "/nonexistent/gh-run-tap-test"})
	if err == nil {
		t.Fatal("Run of a missing program returned no error")
	}
}

func TestEnviron(t *testing.T) {
	got := sysexec.Environ([]string{"A=1", sysexec.SecretEnv + "=x", sysexec.SecretEnv + "_OTHER=2"})
	want := []string{"A=1", sysexec.SecretEnv + "_OTHER=2"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("Environ = %v; want %v", got, want)
	}
}
