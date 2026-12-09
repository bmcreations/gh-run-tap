package onboard

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The state file holds every section 4.7 field, empty ones included, at
// mode 0600, and no secret.
func TestStateFile(t *testing.T) {
	h := configured(t, "darwin")
	b, err := os.ReadFile(h.statePath())
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"v", "secret_store", "secret_created", "service", "public_url", "allow_hosts", "tunnel", "hooks", "skills"} {
		if _, ok := raw[k]; !ok {
			t.Errorf("state lacks %q:\n%s", k, b)
		}
	}
	for _, k := range []string{"hooks", "skills", "allow_hosts"} {
		if string(raw[k]) != "[]" {
			t.Errorf("%s = %s, want []", k, raw[k])
		}
	}
	if m := mode(t, h.statePath()); m != 0o600 {
		t.Errorf("mode %o", m)
	}
}

func TestReadStateRefuses(t *testing.T) {
	dir := t.TempDir()
	uid := os.Getuid()
	p := filepath.Join(dir, "setup.json")

	if _, exists, err := readState(p, uid); err != nil || exists {
		t.Errorf("missing file: %v %v", exists, err)
	}
	os.WriteFile(p, []byte(`{"v":99}`), 0o600)
	if _, _, err := readState(p, uid); err == nil {
		t.Error("accepted version 99")
	}
	os.WriteFile(p, []byte(`{"v":1,"pad":"`+strings.Repeat("x", MaxStateBytes)+`"}`), 0o600)
	if _, _, err := readState(p, uid); err == nil {
		t.Error("accepted a file over the cap")
	}
	os.Remove(p)
	target := filepath.Join(dir, "elsewhere.json")
	os.WriteFile(target, []byte(`{"v":1}`), 0o600)
	os.Symlink(target, p)
	if _, _, err := readState(p, uid); err == nil {
		t.Error("followed a symlink")
	}
}

func TestWriteStateSkipsIdenticalBytes(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "d", "setup.json")
	st := State{V: StateVersion, SecretStore: StoreFile}
	if err := writeState(p, st); err != nil {
		t.Fatal(err)
	}
	fi1, _ := os.Stat(p)
	old := fi1.ModTime().Add(-time.Hour)
	os.Chtimes(p, old, old)
	if err := writeState(p, st); err != nil {
		t.Fatal(err)
	}
	fi2, _ := os.Stat(p)
	if !fi2.ModTime().Equal(old) {
		t.Error("identical state was rewritten")
	}
	if m := mode(t, filepath.Dir(p)); m != 0o700 {
		t.Errorf("dir mode %o", m)
	}
}
