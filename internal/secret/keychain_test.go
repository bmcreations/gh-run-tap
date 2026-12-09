package secret_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/secret"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
)

// fakeSecurity stands in for /usr/bin/security over a Keychain that holds
// at most the one item. It records every call; no test runs the real tool.
type fakeSecurity struct {
	mu    sync.Mutex
	calls []sysexec.Cmd
	item  *string // nil when absent

	// Overrides for the reply to each subcommand, keyed "read", "exists"
	// and "write".
	exit map[string]int
	// lose makes a write report success without storing anything.
	lose bool
	// hang makes every call wait for its context.
	hang bool
}

func (f *fakeSecurity) Run(ctx context.Context, c sysexec.Cmd) (sysexec.Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, c)
	if f.hang {
		f.mu.Unlock()
		<-ctx.Done()
		f.mu.Lock()
		return sysexec.Result{}, ctx.Err()
	}
	kind := "unknown"
	switch {
	case slices.Equal(c.Args, []string{"-i"}):
		kind = "write"
	case len(c.Args) > 0 && c.Args[0] == "find-generic-password" && slices.Contains(c.Args, "-w"):
		kind = "read"
	case len(c.Args) > 0 && c.Args[0] == "find-generic-password":
		kind = "exists"
	case len(c.Args) > 0 && c.Args[0] == "delete-generic-password":
		kind = "delete"
	}
	if code, ok := f.exit[kind]; ok {
		return sysexec.Result{ExitCode: code}, nil
	}
	switch kind {
	case "read", "exists":
		if f.item == nil {
			return sysexec.Result{ExitCode: 44}, nil
		}
		if kind == "read" {
			return sysexec.Result{Stdout: []byte(*f.item + "\n")}, nil
		}
		return sysexec.Result{}, nil
	case "delete":
		if f.item == nil {
			return sysexec.Result{ExitCode: 44}, nil
		}
		f.item = nil
		return sysexec.Result{}, nil
	case "write":
		const prefix = "add-generic-password -s gh-run-tap -a webhook-secret -w "
		line := strings.TrimSuffix(string(c.Stdin), "\n")
		v, ok := strings.CutPrefix(line, prefix)
		if !ok || strings.ContainsAny(v, " \n") {
			return sysexec.Result{ExitCode: 1}, nil
		}
		if f.item != nil {
			return sysexec.Result{ExitCode: 45}, nil
		}
		if !f.lose {
			f.item = &v
		}
		return sysexec.Result{}, nil
	}
	return sysexec.Result{ExitCode: 2}, nil
}

func (f *fakeSecurity) recorded() []sysexec.Cmd {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func darwin(f *fakeSecurity) secret.Keychain {
	return secret.Keychain{Runner: f, GOOS: "darwin"}
}

// Every call runs /usr/bin/security with no environment override, so
// sysexec strips GH_RUN_TAP_SECRET, and the value is in no argv.
func checkCalls(t *testing.T, f *fakeSecurity, value string) {
	t.Helper()
	for _, c := range f.recorded() {
		if c.Path != secret.SecurityPath {
			t.Errorf("ran %s", c.Path)
		}
		if c.Env != nil {
			t.Errorf("call set an environment: %v", c.Env)
		}
		for _, a := range c.Args {
			if value != "" && strings.Contains(a, value) {
				t.Errorf("argv %v holds the secret", c.Args)
			}
			if a == "-U" {
				t.Errorf("argv %v passes -U", c.Args)
			}
		}
	}
}

func TestKeychainLookup(t *testing.T) {
	value := strings.Repeat("d4", 32)

	t.Run("reads the item", func(t *testing.T) {
		f := &fakeSecurity{item: &value}
		got, err := darwin(f).Lookup()
		if err != nil || got != value {
			t.Fatalf("Lookup = %q, %v", got, err)
		}
		want := []string{"find-generic-password", "-s", "gh-run-tap", "-a", "webhook-secret", "-w"}
		if calls := f.recorded(); len(calls) != 1 || !slices.Equal(calls[0].Args, want) {
			t.Fatalf("calls = %+v; want one with %v", calls, want)
		}
		checkCalls(t, f, "")
	})
	t.Run("exit 44 is not found", func(t *testing.T) {
		f := &fakeSecurity{}
		if _, err := darwin(f).Lookup(); !errors.Is(err, secret.ErrNotFound) {
			t.Fatalf("err = %v; want ErrNotFound", err)
		}
	})
	t.Run("other exit is an error", func(t *testing.T) {
		f := &fakeSecurity{exit: map[string]int{"read": 51}}
		_, err := darwin(f).Lookup()
		if err == nil || errors.Is(err, secret.ErrNotFound) || !strings.Contains(err.Error(), "51") {
			t.Fatalf("err = %v; want an error naming status 51", err)
		}
	})
	t.Run("off darwin runs nothing", func(t *testing.T) {
		f := &fakeSecurity{item: &value}
		if _, err := (secret.Keychain{Runner: f, GOOS: "linux"}).Lookup(); !errors.Is(err, secret.ErrNotFound) {
			t.Fatalf("err = %v; want ErrNotFound", err)
		}
		if n := len(f.recorded()); n != 0 {
			t.Fatalf("%d calls on linux", n)
		}
	})
}

// A Keychain prompt nobody answers fails at the timeout instead of hanging,
// and Load then falls through to the file.
func TestKeychainTimeout(t *testing.T) {
	if secret.CommandTimeout != 10*time.Second {
		t.Errorf("CommandTimeout = %v; slice 3 spec section 10 says 10 s", secret.CommandTimeout)
	}
	f := &fakeSecurity{hang: true}
	k := secret.Keychain{Runner: f, GOOS: "darwin", Timeout: 50 * time.Millisecond}
	start := time.Now()
	_, err := k.Lookup()
	if err == nil || errors.Is(err, secret.ErrNotFound) || !strings.Contains(err.Error(), "did not finish") {
		t.Fatalf("err = %v; want a timeout error", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("Lookup took %v", d)
	}

	fv := strings.Repeat("f", 40)
	got, err := secret.Load(env(""), k.Lookup, source(fv, nil))
	if err != nil || got != fv {
		t.Fatalf("Load = %q, %v; want the file's value", got, err)
	}
	got, err = secret.Load(env(""), k.Lookup, source("", secret.ErrNotFound))
	if err == nil || !strings.Contains(err.Error(), "did not finish") {
		t.Fatalf("Load = %q, %v; want the Keychain timeout reported", got, err)
	}
}

// The value goes on the stdin of security -i, never in an argv, and no
// call passes -U.
func TestKeychainWrite(t *testing.T) {
	value := strings.Repeat("e5", 32)

	t.Run("writes on stdin and reads back", func(t *testing.T) {
		f := &fakeSecurity{}
		if err := darwin(f).Write(value); err != nil {
			t.Fatal(err)
		}
		if f.item == nil || *f.item != value {
			t.Fatal("item not stored")
		}
		calls := f.recorded()
		var kinds []string
		for _, c := range calls {
			kinds = append(kinds, strings.Join(c.Args, " "))
		}
		want := []string{
			"find-generic-password -s gh-run-tap -a webhook-secret",
			"-i",
			"find-generic-password -s gh-run-tap -a webhook-secret -w",
		}
		if !slices.Equal(kinds, want) {
			t.Fatalf("calls %q; want %q", kinds, want)
		}
		if got := string(calls[1].Stdin); got != "add-generic-password -s gh-run-tap -a webhook-secret -w "+value+"\n" {
			t.Fatalf("stdin = %q", got)
		}
		for i, c := range calls {
			if i != 1 && c.Stdin != nil {
				t.Errorf("call %d has stdin", i)
			}
		}
		checkCalls(t, f, value)
	})
	t.Run("never replaces an item", func(t *testing.T) {
		old := strings.Repeat("o", 40)
		f := &fakeSecurity{item: &old}
		if err := darwin(f).Write(value); !errors.Is(err, secret.ErrExists) {
			t.Fatalf("err = %v; want ErrExists", err)
		}
		if *f.item != old {
			t.Fatal("item replaced")
		}
		for _, c := range f.recorded() {
			if slices.Equal(c.Args, []string{"-i"}) {
				t.Fatal("ran security -i over an existing item")
			}
		}
	})
	t.Run("unverified when the read-back differs", func(t *testing.T) {
		f := &fakeSecurity{lose: true}
		if err := darwin(f).Write(value); !errors.Is(err, secret.ErrUnverified) {
			t.Fatalf("err = %v; want ErrUnverified", err)
		}
	})
	t.Run("security -i fails", func(t *testing.T) {
		f := &fakeSecurity{exit: map[string]int{"write": 1}}
		err := darwin(f).Write(value)
		if err == nil || strings.Contains(err.Error(), value) {
			t.Fatalf("err = %v; want an error without the value", err)
		}
	})
	t.Run("existence query fails", func(t *testing.T) {
		f := &fakeSecurity{exit: map[string]int{"exists": 36}}
		if err := darwin(f).Write(value); err == nil {
			t.Fatal("Write went ahead after a failed query")
		}
		if n := len(f.recorded()); n != 1 {
			t.Fatalf("%d calls; want 1", n)
		}
	})
	for name, v := range map[string]string{
		"space":        strings.Repeat("a", 20) + " " + strings.Repeat("b", 20),
		"quote":        strings.Repeat("a", 40) + `"`,
		"newline":      strings.Repeat("a", 40) + "\nadd-generic-password",
		"short":        "abc",
		"too long":     strings.Repeat("a", secret.MaxKeychainLen+1),
		"leading dash": "-" + strings.Repeat("a", 40),
	} {
		t.Run("refuses "+name, func(t *testing.T) {
			f := &fakeSecurity{}
			err := darwin(f).Write(v)
			if err == nil {
				t.Fatal("Write accepted it")
			}
			if strings.Contains(err.Error(), v) {
				t.Error("error repeats the value")
			}
			if n := len(f.recorded()); n != 0 {
				t.Fatalf("%d calls for a refused value", n)
			}
		})
	}
	t.Run("off darwin", func(t *testing.T) {
		f := &fakeSecurity{}
		if err := (secret.Keychain{Runner: f, GOOS: "linux"}).Write(value); err == nil {
			t.Fatal("Write on linux succeeded")
		}
		if n := len(f.recorded()); n != 0 {
			t.Fatalf("%d calls on linux", n)
		}
	})
}

func TestKeychainExists(t *testing.T) {
	v := strings.Repeat("v", 40)
	for _, c := range []struct {
		name string
		f    *fakeSecurity
		want bool
	}{
		{"present", &fakeSecurity{item: &v}, true},
		{"absent", &fakeSecurity{}, false},
	} {
		got, err := darwin(c.f).Exists()
		if err != nil || got != c.want {
			t.Errorf("%s: Exists = %v, %v", c.name, got, err)
		}
		for _, call := range c.f.recorded() {
			if slices.Contains(call.Args, "-w") {
				t.Errorf("%s: existence query passed -w", c.name)
			}
		}
	}
}

func TestKeychainDelete(t *testing.T) {
	v := strings.Repeat("v", 40)
	f := &fakeSecurity{item: &v}
	if err := darwin(f).Delete(); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if f.item != nil {
		t.Fatal("the item is still there")
	}
	if err := darwin(f).Delete(); !errors.Is(err, secret.ErrNotFound) {
		t.Fatalf("second Delete = %v, want ErrNotFound", err)
	}
	want := []string{"delete-generic-password", "-s", "gh-run-tap", "-a", "webhook-secret"}
	for _, call := range f.recorded() {
		if call.Path != "/usr/bin/security" || !slices.Equal(call.Args, want) || call.Stdin != nil {
			t.Errorf("call %s %q stdin %q", call.Path, call.Args, call.Stdin)
		}
	}
	failing := &fakeSecurity{item: &v, exit: map[string]int{"delete": 51}}
	if err := darwin(failing).Delete(); err == nil || errors.Is(err, secret.ErrNotFound) {
		t.Fatalf("Delete with exit 51 = %v", err)
	}
	linux := &fakeSecurity{item: &v}
	if err := (secret.Keychain{Runner: linux, GOOS: "linux"}).Delete(); !errors.Is(err, secret.ErrNotFound) || len(linux.recorded()) != 0 {
		t.Fatalf("linux Delete = %v with %d calls", err, len(linux.recorded()))
	}
}
