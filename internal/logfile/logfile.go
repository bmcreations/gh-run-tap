// Package logfile is the daemon's own log file for serve --log-file
// (slice 3 spec section 4.4, Logs): mode 0600, rotated at a size cap with
// one previous file kept, so the log never needs a service manager's
// stdout path or an outside rotator.
package logfile

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"

	"github.com/bmcreations/gh-run-tap/internal/privdir"
)

// Sizes from slice 3 spec section 10.
const (
	// MaxBytes is the size at which the log rotates. With one previous
	// file the log holds at most twice this.
	MaxBytes = 5 << 20
	// CrashMaxBytes is the size over which the crash log is emptied when
	// it is opened.
	CrashMaxBytes = 1 << 20
)

// Previous returns the path the rotated file is kept at.
func Previous(path string) string { return path + ".1" }

// CrashPath returns the crash log beside path: serve.log gives
// serve.crash.log.
func CrashPath(path string) string {
	if base, ok := strings.CutSuffix(path, ".log"); ok {
		return base + ".crash.log"
	}
	return path + ".crash"
}

// Writer appends to a log file and rotates it before a write would take
// it over its cap: the file is renamed to Previous(path), replacing the
// one there, and a new file is opened. A single write is never split
// across the two files. It is safe for concurrent use.
type Writer struct {
	mu   sync.Mutex
	path string
	max  int64
	f    *os.File
	size int64
}

// Open opens path for appending with mode 0600 and rotates at max bytes.
// A missing directory is created with mode 0700. It refuses a symlink,
// a file that is not regular and a file another user owns, and tightens
// a file of its own to 0600.
func Open(path string, max int64) (*Writer, error) {
	if max <= 0 {
		return nil, fmt.Errorf("log size cap %d is not positive", max)
	}
	if err := ensureDir(filepath.Dir(path)); err != nil {
		return nil, err
	}
	f, size, err := open(path, os.O_APPEND)
	if err != nil {
		return nil, err
	}
	return &Writer{path: path, max: max, f: f, size: size}, nil
}

// ensureDir creates a missing directory as privdir does. An existing one
// is left as it is: the log holds no secret, and the file checks in open
// cover a shared directory.
func ensureDir(dir string) error {
	if _, err := os.Lstat(dir); errors.Is(err, os.ErrNotExist) {
		return privdir.Ensure(dir)
	} else if err != nil {
		return err
	}
	return nil
}

func open(path string, flag int) (*os.File, int64, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|flag, 0o600)
	if err != nil {
		return nil, 0, fmt.Errorf("log file: %w", err)
	}
	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, 0, err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	switch {
	case !fi.Mode().IsRegular():
		err = fmt.Errorf("log file %s is not a regular file", path)
	case !ok || int(st.Uid) != os.Getuid():
		err = fmt.Errorf("log file %s is owned by another user", path)
	case fi.Mode().Perm() != 0o600:
		err = f.Chmod(0o600)
	}
	if err != nil {
		f.Close()
		return nil, 0, err
	}
	return f, fi.Size(), nil
}

// Write implements io.Writer.
func (w *Writer) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f == nil {
		return 0, os.ErrClosed
	}
	if w.size > 0 && w.size+int64(len(p)) > w.max {
		w.rotate()
	}
	n, err := w.f.Write(p)
	w.size += int64(n)
	return n, err
}

// rotate moves the file aside and opens a new one. When either step
// fails, writing continues on the open file: a log over its cap is better
// than a daemon that stops on a full disk.
func (w *Writer) rotate() {
	// When the path no longer names the open file, another process has
	// already rotated it; reopen without renaming over Previous.
	cur, err1 := w.f.Stat()
	named, err2 := os.Lstat(w.path)
	if err1 == nil && err2 == nil && os.SameFile(cur, named) {
		if err := os.Rename(w.path, Previous(w.path)); err != nil {
			return
		}
	}
	f, size, err := open(w.path, os.O_APPEND)
	if err != nil {
		return
	}
	w.f.Close()
	w.f, w.size = f, size
}

// Close closes the file.
func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f == nil {
		return nil
	}
	err := w.f.Close()
	w.f = nil
	return err
}

// OpenCrash opens the crash log for runtime/debug.SetCrashOutput, with
// the same checks and mode as Open. A file over CrashMaxBytes is emptied
// first, so the crash log holds at most that plus one crash.
func OpenCrash(path string) (*os.File, error) {
	if err := ensureDir(filepath.Dir(path)); err != nil {
		return nil, err
	}
	f, size, err := open(path, os.O_APPEND)
	if err != nil {
		return nil, err
	}
	if size > CrashMaxBytes {
		if err := f.Truncate(0); err != nil {
			f.Close()
			return nil, err
		}
	}
	return f, nil
}
