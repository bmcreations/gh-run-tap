// Package privdir holds the rule for gh-run-tap's private directory,
// ~/.gh-run-tap: the socket, the secret file and the daemon log all live in
// a directory only this user can enter.
package privdir

import (
	"errors"
	"fmt"
	"os"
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
