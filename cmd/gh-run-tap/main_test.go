package main

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/secret"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

// childEnv marks a re-exec of this test binary as the gh-run-tap command.
const childEnv = "GH_RUN_TAP_TEST_CHILD"

func TestMain(m *testing.M) {
	if os.Getenv(childEnv) == "1" {
		// Never read the real Keychain from a test.
		keychain = func() (string, error) { return "", secret.ErrNotFound }
		os.Exit(run(os.Args[1:], os.Getenv, os.Stdout, os.Stderr))
	}
	os.Exit(testkit.Main(m))
}

func command(t *testing.T, secretValue string, args ...string) (*exec.Cmd, *bytes.Buffer) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, args...)
	cmd.Env = []string{childEnv + "=1", "HOME=" + t.TempDir(), "PATH=/usr/bin:/bin"}
	if secretValue != "" {
		cmd.Env = append(cmd.Env, "GH_RUN_TAP_SECRET="+secretValue)
	}
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	return cmd, &out
}

// Check 9: serve exits non-zero with no secret and with a 31-character one,
// and says why without printing the secret.
func TestServeRefusesWeakSecret(t *testing.T) {
	short := strings.Repeat("s", 31)
	for _, c := range []struct{ name, secret, want string }{
		{"missing", "", "GH_RUN_TAP_SECRET"},
		{"31 characters", short, "32"},
	} {
		t.Run(c.name, func(t *testing.T) {
			sock := filepath.Join(testkit.SocketDir(t), "tap.sock")
			cmd, out := command(t, c.secret, "serve", "--port", "0", "--socket", sock)
			err := cmd.Run()
			testkit.Record(out.Bytes())
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() == 0 {
				t.Fatalf("serve exited with %v, output %q", err, out)
			}
			if !strings.Contains(out.String(), c.want) {
				t.Errorf("output %q does not mention %q", out, c.want)
			}
			if c.secret != "" && strings.Contains(out.String(), c.secret) {
				t.Error("output contains the secret")
			}
			if _, err := os.Stat(sock); !errors.Is(err, os.ErrNotExist) {
				t.Error("socket created despite the refusal")
			}
		})
	}
}

// serve with a good secret runs until SIGTERM, then exits 0 and removes its
// socket.
func TestServeStopsOnSignal(t *testing.T) {
	sock := filepath.Join(testkit.SocketDir(t), "tap.sock")
	cmd, out := command(t, testkit.Secret, "serve", "--port", "0", "--socket", sock)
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
		t.Fatal("serve did not stop on SIGTERM")
	}
	if _, err := os.Stat(sock); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("socket left behind: %v", err)
	}
}

func TestUsage(t *testing.T) {
	var out bytes.Buffer
	if code := run([]string{"stream"}, func(string) string { return "" }, &out, &out); code != 2 {
		t.Errorf("unknown command exit = %d", code)
	}
}

// The agent-agnostic core must not depend on the MCP SDK; only the channel
// adapter and the command do.
func TestCoreHasNoMCPDependency(t *testing.T) {
	for _, pkg := range []string{"event", "hub", "receiver", "secret", "tapsock", "daemon"} {
		out, err := exec.Command("go", "list", "-deps", "github.com/bmcreations/gh-run-tap/internal/"+pkg).CombinedOutput()
		if err != nil {
			t.Fatalf("go list %s: %v\n%s", pkg, err, out)
		}
		if strings.Contains(string(out), "modelcontextprotocol") {
			t.Errorf("internal/%s depends on the MCP SDK", pkg)
		}
	}
}
