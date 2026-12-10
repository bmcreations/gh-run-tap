package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/tapsock"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

// B40: a relative --gh is a usage error, and serve does not start.
func TestServeRelativeGH(t *testing.T) {
	sock := filepath.Join(testkit.SocketDir(t), "tap.sock")
	cmd, out := command(t, testkit.Secret, "serve", "--port", "0", "--socket", sock, "--gh", "bin/gh")
	err := cmd.Run()
	testkit.Record(out.Bytes())
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 2 {
		t.Fatalf("serve exited with %v, want 2; output %q", err, out)
	}
	if !strings.Contains(out.String(), "--gh must be an absolute path") {
		t.Errorf("output %q", out)
	}
	if _, err := os.Stat(sock); !errors.Is(err, os.ErrNotExist) {
		t.Error("socket created despite the usage error")
	}
}

// B40: a --gh that is not there starts the daemon with reconciliation in
// no_gh, and the exit code on SIGTERM is still 0.
func TestServeMissingGH(t *testing.T) {
	sock := filepath.Join(testkit.SocketDir(t), "tap.sock")
	gh := filepath.Join(t.TempDir(), "gh")
	cmd, out := command(t, testkit.Secret, "serve", "--port", "0", "--socket", sock, "--gh", gh)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()
	defer func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			<-waited
		}
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(sock); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("socket never appeared; output %q", out)
		}
		time.Sleep(20 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := tapsock.Dial(ctx, sock)
	if err != nil {
		t.Fatal(err)
	}
	r, err := c.Do(ctx, tapsock.Request{Op: "status"}, nil)
	c.Close()
	if err != nil {
		t.Fatal(err)
	}
	if r.Status == nil || r.Status.Reconcile == nil || r.Status.Reconcile.State != "no_gh" {
		t.Errorf("status %+v", r.Status)
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-waited:
		testkit.Record(out.Bytes())
		if err != nil {
			t.Fatalf("serve exited with %v; output %q", err, out)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not exit")
	}
}
