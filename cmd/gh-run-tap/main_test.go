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
	return commandIn(t, t.TempDir(), secretValue, args...)
}

// commandIn runs the command with HOME set to home.
func commandIn(t *testing.T, home, secretValue string, args ...string) (*exec.Cmd, *bytes.Buffer) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, args...)
	cmd.Env = []string{childEnv + "=1", "HOME=" + home, "PATH=/usr/bin:/bin"}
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
	serveUntilSignal(t, cmd, out, sock)
}

// serve with the secret in the environment needs no HOME: it reads the
// secret file only when the environment and the Keychain have none.
func TestServeWithoutHome(t *testing.T) {
	sock := filepath.Join(testkit.SocketDir(t), "tap.sock")
	cmd, out := command(t, testkit.Secret, "serve", "--port", "0", "--socket", sock)
	env := cmd.Env[:0]
	for _, kv := range cmd.Env {
		if !strings.HasPrefix(kv, "HOME=") {
			env = append(env, kv)
		}
	}
	cmd.Env = env
	serveUntilSignal(t, cmd, out, sock)
}

// serveUntilSignal starts cmd, waits for sock, sends SIGTERM, and checks
// that serve exits 0 and removes the socket.
func serveUntilSignal(t *testing.T, cmd *exec.Cmd, out *bytes.Buffer, sock string) {
	t.Helper()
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
	// The shutdown snapshot lands beside the socket, never in the real
	// ~/.gh-run-tap.
	if fi, err := os.Stat(filepath.Join(filepath.Dir(sock), "state.json")); err != nil || fi.Mode().Perm() != 0o600 {
		t.Errorf("state file beside the socket: %v, %v", fi, err)
	}
}

// writeSecretFile puts value in home/.gh-run-tap/secret at mode.
func writeSecretFile(t *testing.T, home, value string, mode os.FileMode) string {
	t.Helper()
	dir := filepath.Join(home, ".gh-run-tap")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, "secret")
	if err := os.WriteFile(p, []byte(value+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(p, mode); err != nil {
		t.Fatal(err)
	}
	return p
}

func readLog(t *testing.T, p string) string {
	t.Helper()
	fi, err := os.Lstat(p)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode() != 0o600 {
		t.Errorf("%s has mode %v; want 0600", p, fi.Mode())
	}
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	testkit.Record(b)
	return string(b)
}

// serve with no environment secret starts from the 0600 file (B4) and,
// with --log-file, writes its log to a 0600 file instead of stderr, and
// keeps the secret out of it.
func TestServeFromSecretFileWithLogFile(t *testing.T) {
	home := t.TempDir()
	writeSecretFile(t, home, testkit.Secret, 0o600)
	logPath := filepath.Join(home, ".gh-run-tap", "serve.log")
	sock := filepath.Join(testkit.SocketDir(t), "tap.sock")
	cmd, out := commandIn(t, home, "", "serve", "--port", "0", "--socket", sock, "--log-file", logPath)
	serveUntilSignal(t, cmd, out, sock)

	log := readLog(t, logPath)
	for _, want := range []string{"gh-run-tap serve started", "shutting down"} {
		if !strings.Contains(log, want) {
			t.Errorf("log does not hold %q: %q", want, log)
		}
	}
	if strings.Contains(log, testkit.Secret) {
		t.Error("log holds the secret")
	}
	if strings.Contains(out.String(), "serve started") {
		t.Errorf("log lines reached stderr: %q", out)
	}
	readLog(t, filepath.Join(home, ".gh-run-tap", "serve.crash.log"))
}

// A failure to start reaches the log file too, since a service manager
// keeps no stderr (slice 3 spec section 4.4). A refused secret file is
// named.
func TestServeLogsStartupFailure(t *testing.T) {
	for _, c := range []struct {
		name string
		mode os.FileMode // 0 writes no secret file
		want string
	}{
		{"no secret", 0, "no webhook secret"},
		{"loose secret file", 0o644, "chmod 600"},
	} {
		t.Run(c.name, func(t *testing.T) {
			home := t.TempDir()
			want := c.want
			if c.mode != 0 {
				want = writeSecretFile(t, home, testkit.Secret, c.mode)
			}
			logPath := filepath.Join(home, ".gh-run-tap", "serve.log")
			sock := filepath.Join(testkit.SocketDir(t), "tap.sock")
			cmd, out := commandIn(t, home, "", "serve", "--port", "0", "--socket", sock, "--log-file", logPath)
			err := cmd.Run()
			testkit.Record(out.Bytes())
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 1 {
				t.Fatalf("serve exited with %v, output %q", err, out)
			}
			log := readLog(t, logPath)
			for _, got := range []string{out.String(), log} {
				if !strings.Contains(got, want) {
					t.Errorf("%q does not mention %q", got, want)
				}
				if strings.Contains(got, testkit.Secret) {
					t.Error("output holds the secret")
				}
			}
			if _, err := os.Stat(sock); !errors.Is(err, os.ErrNotExist) {
				t.Error("socket created despite the refusal")
			}
		})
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
	for _, pkg := range []string{"event", "hub", "receiver", "secret", "tapsock", "daemon", "tapclient", "t3adapter"} {
		out, err := exec.Command("go", "list", "-deps", "github.com/bmcreations/gh-run-tap/internal/"+pkg).CombinedOutput()
		if err != nil {
			t.Fatalf("go list %s: %v\n%s", pkg, err, out)
		}
		if strings.Contains(string(out), "modelcontextprotocol") {
			t.Errorf("internal/%s depends on the MCP SDK", pkg)
		}
	}
}
