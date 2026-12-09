package secret

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/bmcreations/gh-run-tap/internal/privdir"
)

// maxFileSize caps what Lookup reads from the secret file.
const maxFileSize = 4096

// DefaultFile returns ~/.gh-run-tap/secret under home.
func DefaultFile(home string) string {
	return filepath.Join(home, ".gh-run-tap", "secret")
}

// File is the 0600 secret file source (slice 3 spec section 4.3): one line
// of text, owned by UID, that group and other cannot access.
type File struct {
	Path string
	UID  int // the owner the file must have; os.Getuid() outside tests
}

func (f File) refuse(format string, a ...any) error {
	return fmt.Errorf("refusing the secret file %s: %s", f.Path, fmt.Sprintf(format, a...))
}

// Lookup returns the file's value, or ErrNotFound when the file is
// absent. It refuses a symlink, a file another user owns and a file that
// group or other can access, and names the path in the error. Errors
// never carry the file's content.
func (f File) Lookup() (string, error) {
	fi, err := os.Lstat(f.Path)
	if errors.Is(err, os.ErrNotExist) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return "", f.refuse("it is a symlink")
	}
	// O_NOFOLLOW refuses a symlink swapped in after Lstat; O_NONBLOCK keeps
	// a FIFO from blocking the open. The checks below run on the open file.
	fd, err := os.OpenFile(f.Path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return "", f.refuse("%v", errors.Unwrap(err))
	}
	defer fd.Close()
	if fi, err = fd.Stat(); err != nil {
		return "", err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	switch {
	case !fi.Mode().IsRegular():
		return "", f.refuse("it is not a regular file")
	case !ok || int(st.Uid) != f.UID:
		return "", f.refuse("it is owned by another user")
	case fi.Mode().Perm()&0o077 != 0:
		return "", f.refuse("it has mode %v; run chmod 600 on it", fi.Mode().Perm())
	}
	b, err := io.ReadAll(io.LimitReader(fd, maxFileSize+1))
	if err != nil {
		return "", err
	}
	if len(b) > maxFileSize {
		return "", f.refuse("it is larger than %d bytes", maxFileSize)
	}
	s := strings.TrimSuffix(string(b), "\n")
	s = strings.TrimSuffix(s, "\r")
	if strings.ContainsAny(s, "\r\n") {
		return "", f.refuse("it holds more than one line")
	}
	if s == "" {
		return "", f.refuse("it is empty")
	}
	return s, nil
}

// Write stores value in the file with mode 0600, inside a 0700 directory
// it creates when missing (privdir.Ensure). It returns ErrExists when the
// file exists and never replaces it.
//
// The value is written to a temporary file opened with O_CREAT|O_EXCL at
// 0600 and synced, then hard-linked to the path. link(2) fails when the
// path exists, so the file appears whole or not at all, and a secret is
// never overwritten, which a rename would do.
//
// On a filesystem without hard links, Write creates the path itself with
// O_CREAT|O_EXCL at 0600 (spec section 4.3). That still never overwrites,
// but a crash mid-write can leave a partial file, which Lookup then
// returns or refuses.
func (f File) Write(value string) error {
	if err := checkStorable(value); err != nil {
		return err
	}
	dir := filepath.Dir(f.Path)
	if err := privdir.Ensure(dir); err != nil {
		return err
	}
	if _, err := os.Lstat(f.Path); err == nil {
		return ErrExists
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return err
	}
	tmp := f.Path + ".tmp-" + hex.EncodeToString(suffix[:])
	if err := createSynced(tmp, value); err != nil {
		os.Remove(tmp)
		return err
	}
	err := link(tmp, f.Path)
	// The temporary name goes before anything else can fail. A crash
	// between createSynced and here leaves a 0600 secret.tmp-* file beside
	// the secret; nothing removes it later.
	os.Remove(tmp)
	if noHardLinks(err) {
		err = createSynced(f.Path, value)
	}
	if errors.Is(err, os.ErrExist) {
		return ErrExists
	}
	if err != nil {
		return err
	}
	if d, err := os.Open(dir); err == nil {
		d.Sync()
		d.Close()
	}
	return nil
}

// link is os.Link; tests replace it to act as a filesystem without hard
// links.
var link = os.Link

// noHardLinks reports whether err is link(2) refusing because the
// filesystem does not support hard links.
func noHardLinks(err error) bool {
	for _, e := range []error{syscall.EPERM, syscall.ENOTSUP, syscall.EOPNOTSUPP, syscall.EXDEV, syscall.ENOSYS} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}

// createSynced creates path with O_CREAT|O_EXCL at 0600, writes value and
// a newline, and syncs it. It removes the path when anything after the
// create fails, since the create made it.
func createSynced(path, value string) error {
	fd, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return err
	}
	err = fd.Chmod(0o600)
	if err == nil {
		_, err = fd.WriteString(value + "\n")
	}
	if err == nil {
		err = fd.Sync()
	}
	if cerr := fd.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(path)
	}
	return err
}
