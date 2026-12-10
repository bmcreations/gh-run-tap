package daemon

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/privdir"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
)

// State file rules from slice 4 spec sections 3.2 to 3.4.
const (
	// StateFile is the state file's name in the socket's directory.
	StateFile = "state.json"
	// MaxStateBytes is the largest state file a load reads.
	MaxStateBytes = 16 << 20
	// FlushEvery is how often a dirty state is written.
	FlushEvery = 60 * time.Second
	// StepTimeout bounds each of the three shutdown steps.
	StepTimeout = 5 * time.Second
)

// hooks replace the clock-driven and OS-facing parts in tests. A nil
// field keeps the production behaviour.
type hooks struct {
	uid       *int
	write     func(path string, b []byte) error
	tick      <-chan time.Time
	afterTick func()
	step      time.Duration

	// The reconciler's runner, ticker and per-cycle callback.
	runner    sysexec.Runner
	pollTick  <-chan time.Time
	afterPoll func()
}

func writeState(path string, b []byte) error { return privdir.WriteFile(path, b, 0o600, true) }

// loadState restores h from path (slice 4 spec section 3.3) and returns
// the outcome for the status reply. A file that fails as a whole is moved
// to path.bad, replacing any earlier one, with one log line.
func loadState(path string, uid int, h *hub.Hub, log *slog.Logger) hub.PersistStatus {
	removeTemps(path, log)
	b, err := readState(path, uid)
	if errors.Is(err, fs.ErrNotExist) {
		return hub.PersistStatus{Loaded: hub.LoadedAbsent}
	}
	var res hub.RestoreResult
	if err == nil {
		res, err = h.Restore(b)
	}
	if err != nil {
		bad := path + ".bad"
		rerr := os.Rename(path, bad)
		if rerr != nil {
			// A rename cannot replace a non-empty directory, or put a
			// directory over a file. Clear the old .bad and try once more,
			// or every later save fails against what is left at path.
			if os.RemoveAll(bad) == nil {
				rerr = os.Rename(path, bad)
			}
		}
		if rerr != nil {
			log.Warn("state file unusable, starting empty; it could not be moved aside", "path", path, "err", err.Error(), "rename_err", rerr.Error())
		} else {
			log.Warn("state file unusable, moved aside, starting empty", "path", path, "moved_to", bad, "err", err.Error())
		}
		return hub.PersistStatus{Loaded: hub.LoadedBad}
	}
	log.Info("state restored", "path", path, "runs", res.Runs, "dedupe", res.Dedupe, "dropped", res.Dropped)
	return hub.PersistStatus{Loaded: hub.LoadedOK, RestoredRuns: res.Runs, RestoredDedupe: res.Dedupe, Dropped: res.Dropped}
}

// removeTemps deletes temp files a write left behind when the daemon died
// between create and rename.
func removeTemps(path string, log *slog.Logger) {
	dir, prefix := filepath.Dir(path), filepath.Base(path)+".tmp-"
	ents, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range ents {
		if strings.HasPrefix(e.Name(), prefix) {
			p := filepath.Join(dir, e.Name())
			if err := os.Remove(p); err != nil {
				log.Warn("could not remove a leftover state temp file", "path", p, "err", err.Error())
			}
		}
	}
}

// readState reads path only when it is a regular file of at most
// MaxStateBytes, mode 0600 and owned by uid. It checks before opening, so
// a FIFO or device is never opened, and again on the open descriptor, so a
// swap between the two is caught.
func readState(path string, uid int) ([]byte, error) {
	fi, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if err := checkState(fi, uid); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("%s vanished while opening it", path)
		}
		return nil, err
	}
	defer f.Close()
	ofi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !os.SameFile(fi, ofi) {
		return nil, errors.New("the file changed while opening it")
	}
	if err := checkState(ofi, uid); err != nil {
		return nil, err
	}
	b, err := io.ReadAll(io.LimitReader(f, MaxStateBytes+1))
	if err != nil {
		return nil, err
	}
	if len(b) > MaxStateBytes {
		return nil, fmt.Errorf("over %d bytes", MaxStateBytes)
	}
	return b, nil
}

func checkState(fi fs.FileInfo, uid int) error {
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("not a regular file (%s)", fi.Mode().Type())
	}
	if m := fi.Mode() & (fs.ModePerm | fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky); m != 0o600 {
		return fmt.Errorf("mode %#o, want 0600", fileMode(m))
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return errors.New("no owner information")
	}
	if int(st.Uid) != uid {
		return fmt.Errorf("owned by uid %d, not %d", st.Uid, uid)
	}
	if fi.Size() > MaxStateBytes {
		return fmt.Errorf("%d bytes, over %d", fi.Size(), MaxStateBytes)
	}
	return nil
}

// fileMode turns Go's mode bits into the octal a person reads in ls.
func fileMode(m fs.FileMode) uint32 {
	o := uint32(m.Perm())
	if m&fs.ModeSetuid != 0 {
		o |= 0o4000
	}
	if m&fs.ModeSetgid != 0 {
		o |= 0o2000
	}
	if m&fs.ModeSticky != 0 {
		o |= 0o1000
	}
	return o
}

// save writes the hub's state. The first failure of a streak logs one
// line; the next success logs that saving recovered.
func (d *Daemon) save() error {
	d.saveMu.Lock()
	defer d.saveMu.Unlock()
	snap := d.Hub.Export()
	b, err := json.Marshal(snap)
	if err == nil {
		err = d.write(d.statePath, b)
	}
	if d.Hub.Saved(snap, err) {
		d.log.Warn("state save failed; keeping state in memory and retrying at the next flush", "path", d.statePath, "err", err.Error())
	} else if err == nil && d.saveFailing {
		d.log.Info("state save recovered", "path", d.statePath)
	}
	d.saveFailing = err != nil
	return err
}

// flush writes the state every FlushEvery while it is dirty.
func (d *Daemon) flush(tick <-chan time.Time, after func()) {
	if tick == nil {
		t := time.NewTicker(FlushEvery)
		defer t.Stop()
		tick = t.C
	}
	for {
		select {
		case <-d.stop:
			return
		case <-tick:
			if d.Hub.Dirty() {
				d.save()
			}
			if after != nil {
				after()
			}
		}
	}
}
