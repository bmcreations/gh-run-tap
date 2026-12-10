package onboard

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/bmcreations/gh-run-tap/plugins/gh-run-tap/skills"
)

func (h *harness) skillFile() string {
	return filepath.Join(h.home, ".agents", "skills", "gh-run-tap", "SKILL.md")
}

func wantSkill(t *testing.T, p string) {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("skill not written: %v", err)
	}
	if !bytes.Equal(b, skills.Skill()) {
		t.Errorf("%s differs from the embedded skill", p)
	}
	if fi, _ := os.Stat(p); fi.Mode().Perm() != SkillMode {
		t.Errorf("%s has mode %v", p, fi.Mode().Perm())
	}
}

func recorded(h *harness, p string) (string, bool) {
	for _, s := range h.state().Skills {
		if s.Path == p {
			return s.SHA256, true
		}
	}
	return "", false
}

// S8 under --non-interactive installs only with --skill or --skill-dir,
// and records each path with the hash it wrote.
func TestSetupSkillFlags(t *testing.T) {
	h := newHarness(t, "linux")
	if code := h.setup("--non-interactive"); code != ExitOK {
		t.Fatalf("exit %d\n%s", code, h.stderr)
	}
	if exists(h.skillFile()) {
		t.Fatal("skill written without --skill")
	}
	if !strings.Contains(h.stdout.String(), "pass --skill to install it") {
		t.Errorf("summary does not say how to install:\n%s", h.stdout)
	}

	extra := filepath.Join(h.home, "agent", "skills")
	if code := h.setup("--non-interactive", "--skill-dir", extra); code != ExitOK {
		t.Fatalf("exit %d\n%s", code, h.stderr)
	}
	for _, p := range []string{h.skillFile(), filepath.Join(extra, "gh-run-tap", "SKILL.md")} {
		wantSkill(t, p)
		if sum, ok := recorded(h, p); !ok || sum != sha256Hex(skills.Skill()) {
			t.Errorf("%s recorded as %q, %v", p, sum, ok)
		}
	}
	for _, l := range strings.Split(h.stdout.String(), "\n") {
		if strings.HasPrefix(l, "skill:") && strings.Contains(l, h.home) {
			t.Errorf("summary shows the home path instead of ~: %s", l)
		}
	}
}

// S8 asks with a Yes default, and only when a file would be written.
func TestSetupSkillPrompt(t *testing.T) {
	const q = "Install the agent skill to ~/.agents/skills/gh-run-tap/SKILL.md? [Y/n]"
	for _, tc := range []struct {
		answer string
		want   bool
	}{{"", true}, {"y", true}, {"n", false}} {
		t.Run("answer "+tc.answer, func(t *testing.T) {
			h := configured(t, "linux")
			// The public URL prompt comes first; an empty answer skips it.
			h.interactive("", tc.answer)
			if code := h.setup(); code != ExitOK {
				t.Fatalf("exit %d\n%s\n%s", code, h.stdout, h.stderr)
			}
			if !strings.Contains(h.stderr.String(), q) {
				t.Errorf("prompt missing:\n%s", h.stderr)
			}
			if exists(h.skillFile()) != tc.want {
				t.Errorf("installed = %v, want %v", exists(h.skillFile()), tc.want)
			}
		})
	}

	h := configured(t, "linux")
	if code := h.setup("--non-interactive", "--skill"); code != ExitOK {
		t.Fatalf("exit %d\n%s", code, h.stderr)
	}
	h.stderr.Reset()
	h.interactive("")
	if code := h.setup(); code != ExitOK {
		t.Fatalf("exit %d\n%s", code, h.stderr)
	}
	if strings.Contains(h.stderr.String(), "agent skill") {
		t.Errorf("asked about a skill that is already current:\n%s", h.stderr)
	}
}

// S8 overwrites a file only when its hash equals the recorded one: an
// older copy setup wrote is updated, an edited copy and a file setup did
// not write are left and reported.
func TestSetupSkillOverwrite(t *testing.T) {
	old := []byte("---\nname: gh-run-tap\ndescription: old\n---\nold body\n")
	t.Run("own older copy", func(t *testing.T) {
		h := configured(t, "linux")
		p := h.skillFile()
		os.MkdirAll(filepath.Dir(p), 0o755)
		os.WriteFile(p, old, 0o644)
		st := h.state()
		st.Skills = []SkillState{{Path: p, SHA256: sha256Hex(old)}}
		if err := writeState(h.statePath(), st); err != nil {
			t.Fatal(err)
		}
		if code := h.setup("--non-interactive", "--skill"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.stderr)
		}
		wantSkill(t, p)
		if sum, _ := recorded(h, p); sum != sha256Hex(skills.Skill()) {
			t.Errorf("record not updated: %q", sum)
		}
	})
	for _, tc := range []struct {
		name   string
		record bool
		note   string
	}{
		{"edited copy", true, "it was edited after setup wrote it"},
		{"foreign file", false, "setup did not write it"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := configured(t, "linux")
			p := h.skillFile()
			os.MkdirAll(filepath.Dir(p), 0o755)
			edited := append(old, "my note\n"...)
			os.WriteFile(p, edited, 0o644)
			if tc.record {
				st := h.state()
				st.Skills = []SkillState{{Path: p, SHA256: sha256Hex(old)}}
				if err := writeState(h.statePath(), st); err != nil {
					t.Fatal(err)
				}
			}
			if code := h.setup("--non-interactive", "--skill"); code != ExitOK {
				t.Fatalf("exit %d\n%s", code, h.stderr)
			}
			if b, _ := os.ReadFile(p); !bytes.Equal(b, edited) {
				t.Error("file overwritten")
			}
			if !strings.Contains(h.stdout.String(), tc.note) {
				t.Errorf("summary lacks %q:\n%s", tc.note, h.stdout)
			}
			if _, ok := recorded(h, p); ok != tc.record {
				t.Errorf("recorded = %v", ok)
			}
		})
	}
	t.Run("same bytes, not recorded", func(t *testing.T) {
		// A copy equal to the embedded one that setup did not write stays
		// unrecorded, so uninstall never removes it.
		h := configured(t, "linux")
		p := h.skillFile()
		os.MkdirAll(filepath.Dir(p), 0o755)
		os.WriteFile(p, skills.Skill(), 0o644)
		if code := h.setup("--non-interactive", "--skill"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.stderr)
		}
		if _, ok := recorded(h, p); ok {
			t.Error("recorded a file setup did not write")
		}
	})
	t.Run("symlink", func(t *testing.T) {
		h := configured(t, "linux")
		p := h.skillFile()
		target := filepath.Join(h.home, "elsewhere.md")
		os.WriteFile(target, old, 0o644)
		os.MkdirAll(filepath.Dir(p), 0o755)
		if err := os.Symlink(target, p); err != nil {
			t.Fatal(err)
		}
		if code := h.setup("--non-interactive", "--skill"); code != ExitFailed {
			t.Fatalf("exit %d, want %d\n%s", code, ExitFailed, h.stderr)
		}
		if b, _ := os.ReadFile(target); !bytes.Equal(b, old) {
			t.Error("wrote through the symlink")
		}
		if !strings.Contains(h.stdout.String(), "skill: cannot use ~/.agents/skills/gh-run-tap/SKILL.md: ") {
			t.Errorf("symlink not reported:\n%s", h.stdout)
		}
	})
}

// A failed skill write is reported, the run continues to doctor, and
// setup exits 1.
func TestSetupSkillWriteFails(t *testing.T) {
	h := configured(t, "linux")
	// A read-only skill directory makes the write fail.
	dir := filepath.Dir(h.skillFile())
	os.MkdirAll(dir, 0o755)
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(dir, 0o755) })
	if os.Geteuid() == 0 {
		t.Skip("root ignores the directory mode")
	}
	if code := h.setup("--non-interactive", "--skill"); code != ExitFailed {
		t.Fatalf("exit %d, want %d", code, ExitFailed)
	}
	out := h.stdout.String()
	if !strings.Contains(out, "skill: writing ~/.agents/skills/gh-run-tap/SKILL.md failed") {
		t.Errorf("failure not reported:\n%s", out)
	}
	if !strings.Contains(out, "D9") {
		t.Errorf("doctor did not run after the failure:\n%s", out)
	}
	if len(h.state().Skills) != 0 {
		t.Error("recorded a skill that was not written")
	}
}

// pluginCopy installs a fake Claude Code plugin under ~/claude-config whose
// SKILL.md holds body, and returns that file's path.
func pluginCopy(t *testing.T, h *harness, body []byte) string {
	t.Helper()
	cfg := filepath.Join(h.home, "claude-config")
	h.env.Getenv = func(k string) string {
		if k == "CLAUDE_CONFIG_DIR" {
			return cfg
		}
		return ""
	}
	install := filepath.Join(cfg, "plugins", "cache", "gh-run-tap", "gh-run-tap", "abc123")
	p := filepath.Join(install, "skills", "gh-run-tap", "SKILL.md")
	os.MkdirAll(filepath.Dir(p), 0o755)
	os.WriteFile(p, body, 0o644)
	idx, _ := json.Marshal(map[string]any{
		"version": 2,
		"plugins": map[string]any{
			"gh-run-tap@gh-run-tap": []map[string]any{{"scope": "user", "installPath": install}},
			"other@elsewhere":       []map[string]any{{"scope": "user", "installPath": "/nowhere"}},
		},
	})
	os.WriteFile(filepath.Join(cfg, "plugins", "installed_plugins.json"), idx, 0o644)
	return p
}

// D9 passes when a copy matches the embedded skill and only the plugin
// copy differs. It warns, without failing, when none is found, none
// matches, or a copy outside the plugin differs.
func TestDoctorSkill(t *testing.T) {
	t.Run("absent", func(t *testing.T) {
		h := configured(t, "linux")
		r := h.report()
		wantStatus(t, r, "D9", StatusWarn, "no installed copy found")
		if c := check(t, r, "D9"); !strings.Contains(c.Fix, "setup --skill") {
			t.Errorf("fix = %q", c.Fix)
		}
	})
	t.Run("installed", func(t *testing.T) {
		h := configured(t, "linux")
		if code := h.setup("--non-interactive", "--skill"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.stderr)
		}
		wantStatus(t, h.report(), "D9", StatusOK, "matches this build: ~/.agents/skills/gh-run-tap/SKILL.md")
	})
	t.Run("edited", func(t *testing.T) {
		h := configured(t, "linux")
		if code := h.setup("--non-interactive", "--skill"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.stderr)
		}
		os.WriteFile(h.skillFile(), []byte("edited\n"), 0o644)
		r := h.report()
		wantStatus(t, r, "D9", StatusWarn, "differs from this build")
		if !r.OK {
			t.Error("D9 failed the report")
		}
	})
	t.Run("recorded but gone", func(t *testing.T) {
		h := configured(t, "linux")
		if code := h.setup("--non-interactive", "--skill"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.stderr)
		}
		os.Remove(h.skillFile())
		r := h.report()
		wantStatus(t, r, "D9", StatusWarn, "recorded but gone")
		if c := check(t, r, "D9"); !strings.Contains(c.Fix, "setup --skill") {
			t.Errorf("fix = %q", c.Fix)
		}
	})
	// The fix for the plugin copy does not replace the one for the copy
	// that is gone.
	t.Run("recorded but gone, plugin differs", func(t *testing.T) {
		h := configured(t, "linux")
		if code := h.setup("--non-interactive", "--skill"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.stderr)
		}
		os.Remove(h.skillFile())
		pluginCopy(t, h, []byte("older plugin\n"))
		r := h.report()
		wantStatus(t, r, "D9", StatusWarn, "recorded but gone")
		c := check(t, r, "D9")
		for _, want := range []string{"update whichever is older", "run gh-run-tap setup --skill to write it again"} {
			if !strings.Contains(c.Fix, want) {
				t.Errorf("fix = %q, want it to contain %q", c.Fix, want)
			}
		}
	})
	t.Run("plugin copy", func(t *testing.T) {
		h := configured(t, "linux")
		p := pluginCopy(t, h, skills.Skill())
		wantStatus(t, h.report(), "D9", StatusOK, "matches this build: ~/claude-config/plugins/cache")

		os.WriteFile(p, []byte("older plugin\n"), 0o644)
		r := h.report()
		wantStatus(t, r, "D9", StatusWarn, "differs from this build")
		if c := check(t, r, "D9"); !strings.Contains(c.Fix, "update whichever is older") {
			t.Errorf("fix = %q", c.Fix)
		}
	})
	// The plugin updates only when its version changes, so its copy can
	// come from another release; that is fine while an installed copy
	// matches.
	t.Run("only the plugin copy differs", func(t *testing.T) {
		h := configured(t, "linux")
		if code := h.setup("--non-interactive", "--skill"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.stderr)
		}
		pluginCopy(t, h, []byte("newer plugin\n"))
		r := h.report()
		wantStatus(t, r, "D9", StatusOK, "matches this build: ~/.agents/skills/gh-run-tap/SKILL.md")
		c := check(t, r, "D9")
		if !strings.Contains(c.Detail, "differs from this build: ~/claude-config/plugins/cache") ||
			!strings.Contains(c.Detail, "the plugin's copy is from another release than this binary; Claude Code updates the plugin only when its version changes") {
			t.Errorf("detail = %q", c.Detail)
		}
		if c.Fix != "" {
			t.Errorf("fix = %q", c.Fix)
		}
	})
	t.Run("installed copy edited, plugin matches", func(t *testing.T) {
		h := configured(t, "linux")
		if code := h.setup("--non-interactive", "--skill"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.stderr)
		}
		pluginCopy(t, h, skills.Skill())
		os.WriteFile(h.skillFile(), []byte("edited\n"), 0o644)
		r := h.report()
		wantStatus(t, r, "D9", StatusWarn, "differs from this build: ~/.agents/skills/gh-run-tap/SKILL.md")
		c := check(t, r, "D9")
		if !strings.Contains(c.Fix, "updates a copy it wrote and leaves an edited one") {
			t.Errorf("fix = %q", c.Fix)
		}
		if strings.Contains(c.Fix, "different versions") {
			t.Errorf("fix blames the plugin: %q", c.Fix)
		}
	})
	t.Run("unreadable plugin index", func(t *testing.T) {
		h := configured(t, "linux")
		os.MkdirAll(filepath.Join(h.home, ".claude", "plugins"), 0o755)
		os.WriteFile(filepath.Join(h.home, ".claude", "plugins", "installed_plugins.json"), []byte("{not json"), 0o644)
		wantStatus(t, h.report(), "D9", StatusWarn, "no installed copy found")
	})
	t.Run("json", func(t *testing.T) {
		h := configured(t, "linux")
		if code := h.setup("--non-interactive", "--skill"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.stderr)
		}
		h.stdout.Reset()
		h.doctor("--json")
		var rep Report
		if err := json.Unmarshal(h.stdout.Bytes(), &rep); err != nil {
			t.Fatalf("%v\n%s", err, h.stdout)
		}
		var d9 *Check
		for i := range rep.Checks {
			if rep.Checks[i].ID == "D9" {
				d9 = &rep.Checks[i]
			}
		}
		if d9 == nil || d9.Name != "skill" || d9.Status != StatusOK {
			t.Fatalf("D9 = %+v", d9)
		}
		os.WriteFile(h.skillFile(), []byte("edited\n"), 0o644)
		h.stdout.Reset()
		h.doctor("--json")
		rep = Report{}
		json.Unmarshal(h.stdout.Bytes(), &rep)
		for _, c := range rep.Checks {
			if c.ID == "D9" && c.Status != StatusWarn {
				t.Errorf("edited D9 = %+v", c)
			}
		}
	})
}

// B13: uninstall removes the skill setup wrote only with --skill or a
// typed yes, and a hook failure stops it before the skill.
func TestUninstallSkillConfirm(t *testing.T) {
	install := func(t *testing.T) *harness {
		h := configured(t, "linux")
		if code := h.setup("--non-interactive", "--skill"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.stderr)
		}
		h.stdout.Reset()
		h.stderr.Reset()
		return h
	}
	t.Run("default no", func(t *testing.T) {
		h := install(t)
		h.interactive("", "", "", "")
		h.uninstall()
		if !exists(h.skillFile()) {
			t.Error("removed on an empty answer")
		}
	})
	t.Run("typed yes", func(t *testing.T) {
		h := install(t)
		var lines []string
		for i := 0; i < 6; i++ {
			lines = append(lines, "y")
		}
		h.interactive(lines...)
		h.uninstall()
		if !strings.Contains(h.stderr.String(), "Remove the 1 installed agent skill file(s)? [y/N]") {
			t.Errorf("prompt missing:\n%s", h.stderr)
		}
		if exists(h.skillFile()) {
			t.Error("typed yes did not remove the skill")
		}
	})
	t.Run("dry run", func(t *testing.T) {
		h := install(t)
		snap := h.snapshot()
		if code := h.uninstall("--dry-run", "--skill"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.stderr)
		}
		if !strings.Contains(h.stdout.String(), "skill: remove") {
			t.Errorf("plan lacks the skill:\n%s", h.stdout)
		}
		if !reflect.DeepEqual(snap, h.snapshot()) {
			t.Error("home tree changed")
		}
	})
	t.Run("hook failure stops before the skill", func(t *testing.T) {
		h := withURL(t)
		if code := h.setup("--non-interactive", "--repo", "o/r", "--skill"); code != ExitOK {
			t.Fatalf("setup: exit %d\n%s", code, h.output())
		}
		h.stdout.Reset()
		h.stderr.Reset()
		h.sys.gh.status["DELETE repos/o/r/hooks"] = 500
		h.sys.gh.msg["DELETE repos/o/r/hooks"] = "Server Error"
		if code := h.uninstall("--non-interactive", "--hooks", "--skill"); code != ExitFailed {
			t.Fatalf("exit %d\n%s", code, h.output())
		}
		if !exists(h.skillFile()) {
			t.Error("skill removed after the hook step failed")
		}
		if _, ok := recorded(h, h.skillFile()); !ok {
			t.Error("skill record dropped")
		}
	})
}

// A dry run without --skill shows the question a terminal run would ask.
func TestSetupSkillDryRunAsks(t *testing.T) {
	h := newHarness(t, "linux")
	if code := h.setup("--dry-run"); code != ExitOK {
		t.Fatalf("exit %d\n%s", code, h.stderr)
	}
	if !strings.Contains(h.stdout.String(), "skill: would ask before writing ~/.agents/skills/gh-run-tap/SKILL.md (default yes)") {
		t.Errorf("plan:\n%s", h.stdout)
	}
}

// S8 counts a target it cannot use as a failed step when the person asked
// for the skill, by flag or on a terminal, and S9 exits 1. Under
// --non-interactive without a skill flag nothing is written, so the target
// is only reported.
func TestSetupSkillUnusable(t *testing.T) {
	// symlinked returns a harness whose default skill path is a symlink.
	symlinked := func(t *testing.T) *harness {
		t.Helper()
		h := configured(t, "linux")
		p := h.skillFile()
		os.MkdirAll(filepath.Dir(p), 0o755)
		if err := os.Symlink(filepath.Join(h.home, "elsewhere.md"), p); err != nil {
			t.Fatal(err)
		}
		return h
	}
	t.Run("skill-dir target", func(t *testing.T) {
		h := configured(t, "linux")
		extra := filepath.Join(h.home, "agent", "skills")
		p := filepath.Join(extra, "gh-run-tap", "SKILL.md")
		os.MkdirAll(filepath.Dir(p), 0o755)
		if err := os.Symlink(filepath.Join(h.home, "elsewhere.md"), p); err != nil {
			t.Fatal(err)
		}
		if code := h.setup("--non-interactive", "--skill-dir", extra); code != ExitFailed {
			t.Fatalf("exit %d, want %d\n%s", code, ExitFailed, h.stdout)
		}
		wantSkill(t, h.skillFile())
		out := h.stdout.String()
		if !strings.Contains(out, "skill: cannot use ~/agent/skills/gh-run-tap/SKILL.md: ") {
			t.Errorf("unusable target not reported:\n%s", out)
		}
		if !strings.Contains(out, "D9") {
			t.Errorf("doctor did not run:\n%s", out)
		}
	})
	t.Run("interactive", func(t *testing.T) {
		h := symlinked(t)
		// Only the public URL prompt: nothing would be written, so S8
		// does not ask.
		h.interactive("")
		if code := h.setup(); code != ExitFailed {
			t.Fatalf("exit %d, want %d\n%s", code, ExitFailed, h.stdout)
		}
		if !strings.Contains(h.stdout.String(), "skill: cannot use ~/.agents/skills/gh-run-tap/SKILL.md: ") {
			t.Errorf("unusable target not reported:\n%s", h.stdout)
		}
	})
	t.Run("non-interactive without a skill flag", func(t *testing.T) {
		h := symlinked(t)
		if code := h.setup("--non-interactive"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.stdout)
		}
		out := h.stdout.String()
		if !strings.Contains(out, "skill: left ~/.agents/skills/gh-run-tap/SKILL.md: ") {
			t.Errorf("unusable target not reported:\n%s", out)
		}
		// Exit 0, so no failure line.
		if strings.Contains(out, "skill: cannot use") {
			t.Errorf("reported a failure on exit 0:\n%s", out)
		}
	})
}

// Without --skill, S8 reports a stale copy setup wrote and leaves it.
func TestSetupSkillStaleWithoutFlag(t *testing.T) {
	h := configured(t, "linux")
	p := h.skillFile()
	old := []byte("old\n")
	os.MkdirAll(filepath.Dir(p), 0o755)
	os.WriteFile(p, old, 0o644)
	st := h.state()
	st.Skills = []SkillState{{Path: p, SHA256: sha256Hex(old)}}
	if err := writeState(h.statePath(), st); err != nil {
		t.Fatal(err)
	}
	if code := h.setup("--non-interactive"); code != ExitOK {
		t.Fatalf("exit %d\n%s", code, h.stdout)
	}
	if b, _ := os.ReadFile(p); !bytes.Equal(b, old) {
		t.Error("stale copy overwritten without --skill")
	}
	if !strings.Contains(h.stdout.String(), "skill: ~/.agents/skills/gh-run-tap/SKILL.md is out of date; pass --skill to update it") {
		t.Errorf("summary:\n%s", h.stdout)
	}
}

// A --skill-dir equal to the default root is one target, written and
// recorded once.
func TestSetupSkillDirIsDefault(t *testing.T) {
	h := configured(t, "linux")
	root := filepath.Join(h.home, ".agents", "skills")
	if code := h.setup("--non-interactive", "--skill-dir", root); code != ExitOK {
		t.Fatalf("exit %d\n%s", code, h.stdout)
	}
	wantSkill(t, h.skillFile())
	if n := len(h.state().Skills); n != 1 {
		t.Errorf("%d records, want 1: %+v", n, h.state().Skills)
	}
	if n := strings.Count(h.stdout.String(), "skill: installed"); n != 1 {
		t.Errorf("installed %d times:\n%s", n, h.stdout)
	}
}

// A copy that already holds the embedded bytes under a stale record gets
// its record refreshed, with or without --skill, so uninstall can remove
// it later.
func TestSetupSkillRecordRefresh(t *testing.T) {
	h := configured(t, "linux")
	p := h.skillFile()
	os.MkdirAll(filepath.Dir(p), 0o755)
	os.WriteFile(p, skills.Skill(), 0o644)
	st := h.state()
	st.Skills = []SkillState{{Path: p, SHA256: sha256Hex([]byte("old\n"))}}
	if err := writeState(h.statePath(), st); err != nil {
		t.Fatal(err)
	}
	if code := h.setup("--non-interactive"); code != ExitOK {
		t.Fatalf("exit %d\n%s", code, h.stdout)
	}
	if sum, _ := recorded(h, p); sum != sha256Hex(skills.Skill()) {
		t.Errorf("record = %q", sum)
	}
}

// Uninstall removes the gh-run-tap directory setup made when the skill
// was its only file, and leaves the directory, and the exit code, alone
// when something else is in it. A gh-run-tap directory that is a symlink
// stays, with what it points at, whether or not that is empty.
func TestUninstallSkillDir(t *testing.T) {
	for _, tc := range []struct {
		name        string
		other, link bool
	}{
		{"empty", false, false},
		{"holds another file", true, false},
		{"symlink to an empty directory", false, true},
		{"symlink to a directory with another file", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := configured(t, "linux")
			if code := h.setup("--non-interactive", "--skill"); code != ExitOK {
				t.Fatalf("exit %d\n%s", code, h.stderr)
			}
			dir := filepath.Dir(h.skillFile())
			target := dir
			if tc.link {
				target = filepath.Join(t.TempDir(), "skill")
				if err := os.Rename(dir, target); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, dir); err != nil {
					t.Fatal(err)
				}
			}
			other := filepath.Join(target, "notes.md")
			if tc.other {
				if err := os.WriteFile(other, []byte("mine\n"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if code := h.uninstall("--non-interactive", "--skill"); code != ExitOK {
				t.Fatalf("exit %d\n%s", code, h.output())
			}
			if exists(filepath.Join(target, skills.FileName)) {
				t.Error("skill not removed")
			}
			if tc.link {
				if fi, err := os.Lstat(dir); err != nil || fi.Mode()&os.ModeSymlink == 0 {
					t.Errorf("symlink %s is gone: %v", dir, err)
				}
				if !exists(target) {
					t.Errorf("symlink target %s is gone", target)
				}
			} else if exists(dir) != tc.other {
				t.Errorf("%s exists = %v, want %v", dir, exists(dir), tc.other)
			}
			if tc.other && !exists(other) {
				t.Errorf("%s is gone", other)
			}
			if !exists(filepath.Dir(dir)) {
				t.Error("removed the skills root")
			}
		})
	}
}

// failAfter returns data, then err.
type failAfter struct {
	data []byte
	err  error
}

func (r *failAfter) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, r.err
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

// A read error is returned, not the hash of what was read before it.
func TestReaderSHA256Error(t *testing.T) {
	boom := errors.New("boom")
	sum, err := readerSHA256(&failAfter{data: []byte("partial"), err: boom})
	if !errors.Is(err, boom) || sum != "" {
		t.Errorf("readerSHA256 = %q, %v", sum, err)
	}
	sum, err = readerSHA256(bytes.NewReader([]byte("whole")))
	if err != nil || sum != sha256Hex([]byte("whole")) {
		t.Errorf("readerSHA256 = %q, %v", sum, err)
	}
}
