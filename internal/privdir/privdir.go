// Package privdir holds the rule for gh-run-tap's private directory,
// ~/.gh-run-tap: the socket, the secret file and the daemon log all live in
// a directory only this user can enter.
package privdir

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// Ensure creates dir with mode 0700 when it is missing. An existing dir
// must be a directory owned by this user with no group or other
// permissions; Ensure refuses rather than change it.
func Ensure(dir string) error {
	fi, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
		return os.Chmod(dir, 0o700)
	}
	if err != nil {
		return err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	switch {
	case !fi.IsDir():
		return fmt.Errorf("%s is not a directory", dir)
	case !ok || int(st.Uid) != os.Getuid():
		return fmt.Errorf("%s is not owned by this user", dir)
	case fi.Mode().Perm()&0o077 != 0:
		return fmt.Errorf("%s has mode %v; run chmod 700 on it", dir, fi.Mode().Perm())
	}
	return nil
}

// WriteFile writes b to a temporary file beside path, syncs it and
// renames it over path. private puts the file in a 0700 directory made by
// Ensure; otherwise missing directories get 0755.
func WriteFile(path string, b []byte, mode os.FileMode, private bool) error {
	dir := filepath.Dir(path)
	if private {
		if err := Ensure(dir); err != nil {
			return err
		}
	} else if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return err
	}
	tmp := path + ".tmp-" + hex.EncodeToString(suffix[:])
	fd, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, mode)
	if err != nil {
		return err
	}
	err = fd.Chmod(mode)
	if err == nil {
		_, err = fd.Write(b)
	}
	if err == nil {
		err = fd.Sync()
	}
	if cerr := fd.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		os.Remove(tmp)
	}
	return err
}
