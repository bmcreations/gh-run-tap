package secret_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/bmcreations/gh-run-tap/internal/secret"
)

func env(v string) func(string) string {
	return func(k string) string {
		if k == secret.EnvVar {
			return v
		}
		return ""
	}
}

func source(v string, err error) secret.Lookup {
	return func() (string, error) { return v, err }
}

// called counts calls to a Lookup that must not run.
func called(n *int) secret.Lookup {
	return func() (string, error) { *n++; return strings.Repeat("x", 40), nil }
}

// B4: env, then Keychain, then file; a Keychain error falls through to
// the file and is reported only when the file is absent.
func TestLoad(t *testing.T) {
	good := strings.Repeat("e", 32)
	kc := strings.Repeat("k", 40)
	fv := strings.Repeat("f", 48)
	kcErr := errors.New("reading the Keychain item failed: security exited with status 51")
	fileErr := errors.New("refusing the secret file /x/secret: it is a symlink")
	cases := []struct {
		name     string
		env      string
		kc, file secret.Lookup
		want     string
		wantErr  error
	}{
		{"env wins", good, source(kc, nil), source(fv, nil), good, nil},
		{"keychain when env empty", "", source(kc, nil), source(fv, nil), kc, nil},
		{"file when keychain has none", "", source("", secret.ErrNotFound), source(fv, nil), fv, nil},
		{"file when keychain errors", "", source("", kcErr), source(fv, nil), fv, nil},
		{"keychain error when file absent", "", source("", kcErr), source("", secret.ErrNotFound), "", kcErr},
		{"refused file beats keychain error", "", source("", kcErr), source("", fileErr), "", fileErr},
		{"refused file when keychain has none", "", source("", secret.ErrNotFound), source("", fileErr), "", fileErr},
		{"none", "", source("", secret.ErrNotFound), source("", secret.ErrNotFound), "", secret.ErrNotFound},
		{"nil sources", "", nil, nil, "", secret.ErrNotFound},
		{"empty keychain value falls through", "", source("", nil), source(fv, nil), fv, nil},
		{"short env", strings.Repeat("e", 31), source(kc, nil), nil, "", secret.ErrTooShort},
		{"short keychain", "", source(strings.Repeat("k", 31), nil), source(fv, nil), "", secret.ErrTooShort},
		{"short file", "", nil, source(strings.Repeat("f", 31), nil), "", secret.ErrTooShort},
		{"32 runes counted, not bytes", strings.Repeat("é", 31), nil, nil, "", secret.ErrTooShort},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := secret.Load(env(c.env), c.kc, c.file)
			if !errors.Is(err, c.wantErr) || got != c.want {
				t.Fatalf("Load = %q, %v; want %q, %v", got, err, c.want, c.wantErr)
			}
			if err != nil && c.env != "" && strings.Contains(err.Error(), c.env) {
				t.Error("error repeats the secret")
			}
		})
	}
}

func TestLoadStopsAtFirstSource(t *testing.T) {
	var kcCalls, fileCalls int
	if _, err := secret.Load(env(strings.Repeat("e", 32)), called(&kcCalls), called(&fileCalls)); err != nil {
		t.Fatal(err)
	}
	if kcCalls != 0 || fileCalls != 0 {
		t.Fatalf("env set, yet Keychain ran %d times and file %d", kcCalls, fileCalls)
	}
	if _, err := secret.Load(env(""), source(strings.Repeat("k", 32), nil), called(&fileCalls)); err != nil {
		t.Fatal(err)
	}
	if fileCalls != 0 {
		t.Fatal("Keychain held the secret, yet the file was read")
	}
}

func TestNotFoundNamesEverySource(t *testing.T) {
	for _, want := range []string{secret.EnvVar, secret.KeychainService, secret.KeychainAccount, "~/.gh-run-tap/secret"} {
		if !strings.Contains(secret.ErrNotFound.Error(), want) {
			t.Errorf("ErrNotFound does not name %q", want)
		}
	}
}

// writeSecret writes content at mode into a fresh 0700 directory.
func writeSecret(t *testing.T, content string, mode os.FileMode) secret.File {
	t.Helper()
	dir := filepath.Join(t.TempDir(), ".gh-run-tap")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, "secret")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	// Chmod, since the umask would narrow a WriteFile mode.
	if err := os.Chmod(p, mode); err != nil {
		t.Fatal(err)
	}
	return secret.File{Path: p, UID: os.Getuid()}
}

// B4: the file source reads one line and refuses a symlink, loose modes
// and another owner, naming the path and never the content.
func TestFileLookup(t *testing.T) {
	value := strings.Repeat("a1", 32)

	t.Run("one line with newline", func(t *testing.T) {
		f := writeSecret(t, value+"\n", 0o600)
		if got, err := f.Lookup(); err != nil || got != value {
			t.Fatalf("Lookup = %q, %v", got, err)
		}
	})
	t.Run("no trailing newline", func(t *testing.T) {
		f := writeSecret(t, value, 0o400)
		if got, err := f.Lookup(); err != nil || got != value {
			t.Fatalf("Lookup = %q, %v", got, err)
		}
	})
	t.Run("absent", func(t *testing.T) {
		f := secret.File{Path: filepath.Join(t.TempDir(), "secret"), UID: os.Getuid()}
		if _, err := f.Lookup(); !errors.Is(err, secret.ErrNotFound) {
			t.Fatalf("Lookup err = %v; want ErrNotFound", err)
		}
	})

	refused := map[string]func(t *testing.T) secret.File{
		"symlink": func(t *testing.T) secret.File {
			target := writeSecret(t, value+"\n", 0o600)
			link := filepath.Join(filepath.Dir(target.Path), "link")
			if err := os.Symlink(target.Path, link); err != nil {
				t.Fatal(err)
			}
			return secret.File{Path: link, UID: os.Getuid()}
		},
		"mode 0644": func(t *testing.T) secret.File { return writeSecret(t, value+"\n", 0o644) },
		"mode 0640": func(t *testing.T) secret.File { return writeSecret(t, value+"\n", 0o640) },
		"mode 0604": func(t *testing.T) secret.File { return writeSecret(t, value+"\n", 0o604) },
		"another owner": func(t *testing.T) secret.File {
			f := writeSecret(t, value+"\n", 0o600)
			f.UID = os.Getuid() + 1
			return f
		},
		"two lines": func(t *testing.T) secret.File { return writeSecret(t, value+"\n"+value+"\n", 0o600) },
		"empty":     func(t *testing.T) secret.File { return writeSecret(t, "", 0o600) },
		"too large": func(t *testing.T) secret.File { return writeSecret(t, strings.Repeat(value, 100), 0o600) },
		"directory": func(t *testing.T) secret.File {
			p := filepath.Join(t.TempDir(), "secret")
			if err := os.Mkdir(p, 0o700); err != nil {
				t.Fatal(err)
			}
			return secret.File{Path: p, UID: os.Getuid()}
		},
		"fifo": func(t *testing.T) secret.File {
			p := filepath.Join(t.TempDir(), "secret")
			if err := syscall.Mkfifo(p, 0o600); err != nil {
				t.Skip("mkfifo:", err)
			}
			return secret.File{Path: p, UID: os.Getuid()}
		},
	}
	for name, make := range refused {
		t.Run(name, func(t *testing.T) {
			f := make(t)
			got, err := f.Lookup()
			if err == nil || errors.Is(err, secret.ErrNotFound) {
				t.Fatalf("Lookup = %q, %v; want a refusal", got, err)
			}
			if !strings.Contains(err.Error(), f.Path) {
				t.Errorf("error %q does not name %s", err, f.Path)
			}
			if strings.Contains(err.Error(), value) {
				t.Error("error repeats the secret")
			}
			// Load reports the refusal, not a not-found.
			if _, lerr := secret.Load(env(""), source("", secret.ErrNotFound), f.Lookup); lerr == nil || errors.Is(lerr, secret.ErrNotFound) {
				t.Errorf("Load err = %v; want the refusal", lerr)
			}
		})
	}
}

// The writer creates the file at 0600 in a 0700 directory, never replaces
// one, and leaves no temporary file.
func TestFileWrite(t *testing.T) {
	value := strings.Repeat("c3", 32)

	t.Run("creates", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), ".gh-run-tap")
		f := secret.File{Path: filepath.Join(dir, "secret"), UID: os.Getuid()}
		if err := f.Write(value); err != nil {
			t.Fatal(err)
		}
		assertMode(t, dir, 0o700|os.ModeDir)
		assertMode(t, f.Path, 0o600)
		if b, _ := os.ReadFile(f.Path); string(b) != value+"\n" {
			t.Fatalf("file holds %q", b)
		}
		if got, err := f.Lookup(); err != nil || got != value {
			t.Fatalf("read back = %q, %v", got, err)
		}
		assertOnly(t, dir, "secret")
	})
	t.Run("never replaces", func(t *testing.T) {
		f := writeSecret(t, "existing-value-that-must-stay-put-0123\n", 0o600)
		if err := f.Write(value); !errors.Is(err, secret.ErrExists) {
			t.Fatalf("Write err = %v; want ErrExists", err)
		}
		if b, _ := os.ReadFile(f.Path); string(b) != "existing-value-that-must-stay-put-0123\n" {
			t.Fatalf("existing file changed to %q", b)
		}
		assertOnly(t, filepath.Dir(f.Path), "secret")
	})
	// A filesystem without hard links: Write creates the path itself, still
	// never replacing a file that appeared in the meantime.
	noLinks := func(t *testing.T, before func(newname string)) {
		t.Cleanup(secret.SetLink(func(_, newname string) error {
			before(newname)
			return &os.LinkError{Op: "link", New: newname, Err: syscall.ENOTSUP}
		}))
	}
	t.Run("without hard links", func(t *testing.T) {
		noLinks(t, func(string) {})
		dir := filepath.Join(t.TempDir(), ".gh-run-tap")
		f := secret.File{Path: filepath.Join(dir, "secret"), UID: os.Getuid()}
		if err := f.Write(value); err != nil {
			t.Fatal(err)
		}
		assertMode(t, f.Path, 0o600)
		if got, err := f.Lookup(); err != nil || got != value {
			t.Fatalf("read back = %q, %v", got, err)
		}
		assertOnly(t, dir, "secret")
	})
	t.Run("without hard links never replaces", func(t *testing.T) {
		const other = "written-by-someone-else-meanwhile-0123\n"
		noLinks(t, func(p string) {
			if err := os.WriteFile(p, []byte(other), 0o600); err != nil {
				t.Fatal(err)
			}
		})
		dir := filepath.Join(t.TempDir(), ".gh-run-tap")
		f := secret.File{Path: filepath.Join(dir, "secret"), UID: os.Getuid()}
		if err := f.Write(value); !errors.Is(err, secret.ErrExists) {
			t.Fatalf("Write err = %v; want ErrExists", err)
		}
		if b, _ := os.ReadFile(f.Path); string(b) != other {
			t.Fatalf("file changed to %q", b)
		}
		assertOnly(t, dir, "secret")
	})
	t.Run("link error leaves nothing", func(t *testing.T) {
		t.Cleanup(secret.SetLink(func(_, newname string) error {
			return &os.LinkError{Op: "link", New: newname, Err: syscall.EIO}
		}))
		dir := filepath.Join(t.TempDir(), ".gh-run-tap")
		f := secret.File{Path: filepath.Join(dir, "secret"), UID: os.Getuid()}
		if err := f.Write(value); !errors.Is(err, syscall.EIO) {
			t.Fatalf("Write err = %v; want EIO", err)
		}
		assertOnly(t, dir)
	})
	t.Run("never replaces a symlink", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), ".gh-run-tap")
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		target := filepath.Join(t.TempDir(), "elsewhere")
		p := filepath.Join(dir, "secret")
		if err := os.Symlink(target, p); err != nil {
			t.Fatal(err)
		}
		if err := (secret.File{Path: p, UID: os.Getuid()}).Write(value); !errors.Is(err, secret.ErrExists) {
			t.Fatalf("Write err = %v; want ErrExists", err)
		}
		if _, err := os.Lstat(target); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("Write followed the symlink")
		}
	})
	t.Run("refuses a loose directory", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), ".gh-run-tap")
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		f := secret.File{Path: filepath.Join(dir, "secret"), UID: os.Getuid()}
		if err := f.Write(value); err == nil {
			t.Fatal("Write accepted a 0755 directory")
		}
		assertOnly(t, dir)
	})
	for name, v := range map[string]string{
		"short":   strings.Repeat("s", 31),
		"newline": value + "\n" + value,
		"nul":     value + "\x00",
	} {
		t.Run("refuses "+name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), ".gh-run-tap")
			f := secret.File{Path: filepath.Join(dir, "secret"), UID: os.Getuid()}
			if err := f.Write(v); err == nil {
				t.Fatal("Write accepted it")
			} else if strings.Contains(err.Error(), v) {
				t.Error("error repeats the value")
			}
			if _, err := os.Lstat(f.Path); !errors.Is(err, os.ErrNotExist) {
				t.Error("file written")
			}
		})
	}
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

// assertOnly checks dir holds exactly names.
func assertOnly(t *testing.T, dir string, names ...string) {
	t.Helper()
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, e := range ents {
		got = append(got, e.Name())
	}
	if strings.Join(got, ",") != strings.Join(names, ",") {
		t.Errorf("%s holds %v; want %v", dir, got, names)
	}
}
