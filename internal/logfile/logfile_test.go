package logfile_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/daemon"
	"github.com/bmcreations/gh-run-tap/internal/logfile"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

func TestMain(m *testing.M) { os.Exit(testkit.Main(m)) }

func TestDefaults(t *testing.T) {
	if logfile.MaxBytes != 5*1024*1024 || logfile.CrashMaxBytes != 1024*1024 {
		t.Fatalf("caps %d, %d; slice 3 spec section 10 says 5 MiB and 1 MiB", logfile.MaxBytes, logfile.CrashMaxBytes)
	}
	if got := logfile.CrashPath("/h/.gh-run-tap/serve.log"); got != "/h/.gh-run-tap/serve.crash.log" {
		t.Errorf("CrashPath = %s", got)
	}
	if got := logfile.CrashPath("/h/daemon.out"); got != "/h/daemon.out.crash" {
		t.Errorf("CrashPath = %s", got)
	}
}

func open(t *testing.T, path string, max int64) *logfile.Writer {
	t.Helper()
	w, err := logfile.Open(path, max)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { w.Close() })
	return w
}

func write(t *testing.T, w *logfile.Writer, s string) {
	t.Helper()
	if n, err := w.Write([]byte(s)); err != nil || n != len(s) {
		t.Fatalf("Write = %d, %v", n, err)
	}
}

func content(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func assertMode(t *testing.T, p string, want os.FileMode) {
	t.Helper()
	fi, err := os.Lstat(p)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode() != want {
		t.Errorf("%s has mode %v; want %v", p, fi.Mode(), want)
	}
}

func assertAbsent(t *testing.T, p string) {
	t.Helper()
	if _, err := os.Lstat(p); !os.IsNotExist(err) {
		t.Errorf("%s exists: %v", p, err)
	}
}

// B17 (log half): the file rotates when a write would take it over the
// cap, exactly at the cap it does not, and only one previous file is kept.
func TestRotationBoundary(t *testing.T) {
	p := filepath.Join(t.TempDir(), "serve.log")
	prev := logfile.Previous(p)
	w := open(t, p, 100)

	a, b := strings.Repeat("a", 60), strings.Repeat("b", 40)
	write(t, w, a)
	write(t, w, b) // 100 bytes: at the cap, not over it
	if got := content(t, p); got != a+b {
		t.Fatalf("log = %q", got)
	}
	assertAbsent(t, prev)

	write(t, w, "c") // 101 would cross the cap
	if got := content(t, prev); got != a+b {
		t.Fatalf("previous = %q; want the first 100 bytes", got)
	}
	if got := content(t, p); got != "c" {
		t.Fatalf("log = %q; want %q", got, "c")
	}

	d := strings.Repeat("d", 99)
	write(t, w, d) // 100 again
	write(t, w, "e")
	if got := content(t, prev); got != "c"+d {
		t.Fatalf("previous = %q; want the second generation", got)
	}
	if got := content(t, p); got != "e" {
		t.Fatalf("log = %q", got)
	}
	assertAbsent(t, prev+".1")
	assertAbsent(t, p+".2")
	assertMode(t, p, 0o600)
	assertMode(t, prev, 0o600)
}

// A write larger than the cap is never split: it lands whole in a fresh
// file, which rotates on the next write.
func TestOversizedWrite(t *testing.T) {
	p := filepath.Join(t.TempDir(), "serve.log")
	w := open(t, p, 10)
	big := strings.Repeat("x", 25)
	write(t, w, big)
	if got := content(t, p); got != big {
		t.Fatalf("log = %q", got)
	}
	write(t, w, "y")
	if content(t, logfile.Previous(p)) != big || content(t, p) != "y" {
		t.Fatal("oversized write not rotated whole")
	}
}

// A restarted daemon counts the bytes already in the file.
func TestReopenCountsExistingBytes(t *testing.T) {
	p := filepath.Join(t.TempDir(), "serve.log")
	old := strings.Repeat("o", 95)
	if err := os.WriteFile(p, []byte(old), 0o600); err != nil {
		t.Fatal(err)
	}
	w := open(t, p, 100)
	write(t, w, "12345") // 100
	assertAbsent(t, logfile.Previous(p))
	write(t, w, "6")
	if got := content(t, logfile.Previous(p)); got != old+"12345" {
		t.Fatalf("previous = %q", got)
	}
}

func TestOpenPermissions(t *testing.T) {
	t.Run("creates the directory 0700 and the file 0600", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), ".gh-run-tap")
		p := filepath.Join(dir, "serve.log")
		w := open(t, p, 100)
		write(t, w, "x")
		assertMode(t, dir, os.ModeDir|0o700)
		assertMode(t, p, 0o600)
	})
	t.Run("tightens its own loose file", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "serve.log")
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, 0o644); err != nil {
			t.Fatal(err)
		}
		open(t, p, 100)
		assertMode(t, p, 0o600)
	})
	t.Run("refuses a symlink", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, "target")
		p := filepath.Join(dir, "serve.log")
		if err := os.Symlink(target, p); err != nil {
			t.Fatal(err)
		}
		if w, err := logfile.Open(p, 100); err == nil {
			w.Close()
			t.Fatal("Open followed a symlink")
		}
		assertAbsent(t, target)
	})
	t.Run("refuses a directory", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "serve.log")
		if err := os.Mkdir(p, 0o700); err != nil {
			t.Fatal(err)
		}
		if w, err := logfile.Open(p, 100); err == nil {
			w.Close()
			t.Fatal("Open accepted a directory")
		}
	})
	t.Run("refuses a zero cap", func(t *testing.T) {
		if _, err := logfile.Open(filepath.Join(t.TempDir(), "serve.log"), 0); err == nil {
			t.Fatal("Open accepted cap 0")
		}
	})
}

// Concurrent loggers never split a line across files or exceed twice the
// cap on disk.
func TestConcurrentWritesStayWhole(t *testing.T) {
	p := filepath.Join(t.TempDir(), "serve.log")
	const max = 4096
	w := open(t, p, max)
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 200 {
				fmt.Fprintf(w, "goroutine=%d line=%04d %s\n", g, i, strings.Repeat("z", 20))
			}
		}()
	}
	wg.Wait()
	total := 0
	for _, f := range []string{p, logfile.Previous(p)} {
		c := content(t, f)
		total += len(c)
		if len(c) > max {
			t.Errorf("%s holds %d bytes, over the cap", f, len(c))
		}
		for _, line := range strings.Split(strings.TrimSuffix(c, "\n"), "\n") {
			if !strings.HasPrefix(line, "goroutine=") || !strings.HasSuffix(line, strings.Repeat("z", 20)) {
				t.Fatalf("split line %q in %s", line, f)
			}
		}
	}
	if total > 2*max {
		t.Fatalf("%d bytes on disk; cap is %d", total, 2*max)
	}
}

func TestWriteAfterClose(t *testing.T) {
	w, err := logfile.Open(filepath.Join(t.TempDir(), "serve.log"), 100)
	if err != nil {
		t.Fatal(err)
	}
	w.Close()
	if _, err := w.Write([]byte("x")); err == nil {
		t.Fatal("Write after Close succeeded")
	}
}

func TestOpenCrash(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "serve.crash.log")

	small := "previous crash\n"
	if err := os.WriteFile(p, []byte(small), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := logfile.OpenCrash(p)
	if err != nil {
		t.Fatal(err)
	}
	f.WriteString("next\n")
	f.Close()
	if got := content(t, p); got != small+"next\n" {
		t.Fatalf("crash log = %q; want it kept under the cap", got)
	}

	if err := os.WriteFile(p, bytes.Repeat([]byte("c"), logfile.CrashMaxBytes+1), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(p, 0o644); err != nil {
		t.Fatal(err)
	}
	f, err = logfile.OpenCrash(p)
	if err != nil {
		t.Fatal(err)
	}
	f.WriteString("fresh\n")
	f.Close()
	if got := content(t, p); got != "fresh\n" {
		t.Fatalf("crash log holds %d bytes; want it emptied over the cap", len(got))
	}
	assertMode(t, p, 0o600)
}

// The daemon's log, rotated, holds no secret: signed deliveries, a bad
// signature and a disallowed Host all log, and the scan covers both files.
func TestRotatedDaemonLogHoldsNoSecret(t *testing.T) {
	p := filepath.Join(t.TempDir(), "serve.log")
	w := open(t, p, 512)
	d, err := daemon.Start(daemon.Config{
		Secret:     testkit.Secret,
		Port:       0,
		SocketPath: filepath.Join(testkit.SocketDir(t), "tap.sock"),
		Logger:     slog.New(slog.NewTextHandler(w, nil)),
		Now:        testkit.Clock(testkit.Now),
	})
	if err != nil {
		t.Fatal(err)
	}
	body := testkit.Fixture(t, "completed.payload.json")
	post := func(guid, sig, host string) {
		req, err := http.NewRequest(http.MethodPost, "http://"+d.Addr().String()+"/webhook", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if host != "" {
			req.Host = host
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-GitHub-Event", "workflow_run")
		req.Header.Set("X-GitHub-Delivery", guid)
		req.Header.Set("X-Hub-Signature-256", sig)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}
	for i := range 6 {
		post(fmt.Sprintf("signed-%d", i), testkit.Sign(testkit.Secret, body), "")
		post(fmt.Sprintf("forged-%d", i), testkit.Sign("another-synthetic-secret-0123456789", body), "")
		post(fmt.Sprintf("host-%d", i), testkit.Sign(testkit.Secret, body), "evil.example:443")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := d.Close(ctx); err != nil {
		t.Fatal(err)
	}
	w.Close()

	prev := logfile.Previous(p)
	for _, f := range []string{p, prev} {
		c := content(t, f)
		testkit.Record([]byte(c))
		if strings.Contains(c, testkit.Secret) {
			t.Fatalf("%s holds the secret", f)
		}
		assertMode(t, f, 0o600)
	}
	if !strings.Contains(content(t, prev)+content(t, p), "signed-") {
		t.Fatal("log holds no delivery; the scan checked nothing")
	}
}
