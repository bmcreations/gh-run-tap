package sysexec_test

import (
	"context"
	"errors"
	"io"
	"os"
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
	case "sleep":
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
