package onboard

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"github.com/bmcreations/gh-run-tap/internal/privdir"
)

// StateVersion is the state file's "v".
const StateVersion = 1

// MaxStateBytes caps what a read of the state file takes (section 10).
const MaxStateBytes = 64 << 10

// Secret store names.
const (
	StoreKeychain = "keychain"
	StoreFile     = "file"
)

// Service manager kinds.
const (
	kindLaunchd = "launchd"
	kindSystemd = "systemd"
)

// State is ~/.gh-run-tap/setup.json: setup's memory of what it did (slice
// 3 spec section 4.7, choice 11.10). It never holds the secret.
type State struct {
	V             int    `json:"v"`
	SecretStore   string `json:"secret_store"`
	SecretCreated bool   `json:"secret_created"`
	// Service is nil when setup installed none.
	Service *ServiceState `json:"service"`
	// ServiceSkipped records setup --no-service, so doctor's D5 warns
	// instead of failing on the missing unit.
	ServiceSkipped bool        `json:"service_skipped,omitempty"`
	PublicURL      string      `json:"public_url"`
	AllowHosts     []string    `json:"allow_hosts"`
	Tunnel         TunnelState `json:"tunnel"`
	Hooks          []HookState `json:"hooks"`
	// HookRefusals records the targets where GitHub refused setup's new
	// hook with a 422, so D10 can tell that from a setup that never
	// reached the webhook step; both leave no hook recorded.
	HookRefusals []HookRefusal `json:"hook_refusals,omitempty"`
	Skills       []SkillState  `json:"skills"`
}

// ServiceState records the unit setup wrote. Port and Socket are what the
// unit passes to serve, so doctor renders the same unit setup did.
type ServiceState struct {
	Kind     string `json:"kind"`
	UnitPath string `json:"unit_path"`
	Binary   string `json:"binary_path"`
	Port     int    `json:"port"`
	Socket   string `json:"socket,omitempty"`
}

// TunnelState records the Funnel S5 started or adopted. StartedBySetup is
// true only for one setup started, the only kind uninstall --tunnel
// removes. The other fields are what that removal checks: the /webhook
// handler on Host:HTTPSPort still proxies to Target.
type TunnelState struct {
	Kind           string `json:"kind"`
	StartedBySetup bool   `json:"started_by_setup"`
	HTTPSPort      int    `json:"https_port,omitempty"`
	Path           string `json:"path,omitempty"`
	Host           string `json:"host,omitempty"`
	Target         string `json:"target,omitempty"`
}

// HookState records one webhook setup created or adopted. Created is
// true only for a hook setup made, the only kind uninstall --hooks deletes.
type HookState struct {
	Scope   string `json:"scope"`
	Target  string `json:"target"`
	ID      int64  `json:"id"`
	Created bool   `json:"created"`
}

// HookRefusal is a target where GitHub answered setup's hook create with a
// 422. setup drops it once it records a hook for that target.
type HookRefusal struct {
	Scope  string `json:"scope"`
	Target string `json:"target"`
}

// SkillState records one skill file setup wrote and its SHA-256.
type SkillState struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

func (s *State) normalize() {
	s.V = StateVersion
	if s.AllowHosts == nil {
		s.AllowHosts = []string{}
	}
	if s.Hooks == nil {
		s.Hooks = []HookState{}
	}
	if s.Skills == nil {
		s.Skills = []SkillState{}
	}
}

func (s State) encode() ([]byte, error) {
	s.normalize()
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(b, '\n'), nil
}

// readState reads the state file. A missing file is an empty state and
// exists false. It refuses a symlink, a file of another owner and a file
// over MaxStateBytes.
func readState(path string, uid int) (st State, exists bool, err error) {
	fd, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, os.ErrNotExist) {
		st.normalize()
		return st, false, nil
	}
	if err != nil {
		return st, false, fmt.Errorf("reading %s: %v", path, errors.Unwrap(err))
	}
	defer fd.Close()
	fi, err := fd.Stat()
	if err != nil {
		return st, false, err
	}
	if s, ok := fi.Sys().(*syscall.Stat_t); !fi.Mode().IsRegular() || !ok || int(s.Uid) != uid {
		return st, false, fmt.Errorf("refusing %s: not a regular file owned by this user", path)
	}
	b, err := io.ReadAll(io.LimitReader(fd, MaxStateBytes+1))
	if err != nil {
		return st, false, err
	}
	if len(b) > MaxStateBytes {
		return st, false, fmt.Errorf("refusing %s: larger than %d bytes", path, MaxStateBytes)
	}
	if err := json.Unmarshal(b, &st); err != nil {
		return st, false, fmt.Errorf("%s is not valid JSON: %v", path, err)
	}
	if st.V != StateVersion {
		return st, false, fmt.Errorf("%s has version %d; this build reads %d", path, st.V, StateVersion)
	}
	st.normalize()
	return st, true, nil
}

// writeState writes st to path with mode 0600 through a temporary file and
// a rename. It writes nothing when the file already holds the same bytes,
// so a run that changes nothing leaves the mtime alone.
func writeState(path string, st State) error {
	b, err := st.encode()
	if err != nil {
		return err
	}
	if old, err := os.ReadFile(path); err == nil && bytes.Equal(old, b) {
		return nil
	}
	return writeFileAtomic(path, b, 0o600, true)
}

// writeFileAtomic writes b to a temporary file beside path, syncs it and
// renames it over path. private puts the file in a 0700 directory made by
// privdir.Ensure; otherwise missing directories get 0755.
func writeFileAtomic(path string, b []byte, mode os.FileMode, private bool) error {
	dir := filepath.Dir(path)
	if private {
		if err := privdir.Ensure(dir); err != nil {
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
