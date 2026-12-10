package onboard

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/bmcreations/gh-run-tap/internal/privdir"
	"github.com/bmcreations/gh-run-tap/plugins/gh-run-tap/skills"
)

// SkillMode is the mode of a skill file setup writes. Missing directories
// above it get 0755.
const SkillMode = 0o644

// MaxPluginIndexBytes caps the read of Claude Code's installed_plugins.json.
const MaxPluginIndexBytes = 1 << 20

// defaultSkillRoot is the skills directory setup writes by default (slice
// 3 spec section 3.4, choice 11.7).
func (e *Env) defaultSkillRoot() string { return filepath.Join(e.Home, ".agents", "skills") }

// skillPath is where the skill lives under a skills directory.
func skillPath(root string) string { return filepath.Join(root, skills.Name, skills.FileName) }

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func (st *State) skillRecord(path string) int {
	for i, s := range st.Skills {
		if s.Path == path {
			return i
		}
	}
	return -1
}

func (st *State) recordSkill(path, sum string) {
	if i := st.skillRecord(path); i >= 0 {
		st.Skills[i].SHA256 = sum
		return
	}
	st.Skills = append(st.Skills, SkillState{Path: path, SHA256: sum})
}

// skillAction is what S8 does with one target path.
type skillAction int

const (
	skillWrite    skillAction = iota // absent: write and record
	skillUpdate                      // setup's own older copy: overwrite and record
	skillCurrent                     // already the embedded bytes
	skillEdited                      // changed since setup wrote it: leave
	skillForeign                     // not written by setup and different: leave
	skillUnusable                    // not a regular file, or unreadable: leave
)

type skillTarget struct {
	path   string
	action skillAction
	err    error
}

// classifySkill decides what S8 does with path. A file is overwritten only
// when its hash equals the one setup recorded for it.
func (s *setupRun) classifySkill(path, want string) skillTarget {
	t := skillTarget{path: path}
	sum, err := fileSHA256(path)
	rec := s.st.skillRecord(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		t.action = skillWrite
	case err != nil:
		t.action, t.err = skillUnusable, err
	case sum == want:
		t.action = skillCurrent
	case rec >= 0 && s.st.Skills[rec].SHA256 == sum:
		t.action = skillUpdate
	case rec >= 0:
		t.action = skillEdited
	default:
		t.action = skillForeign
	}
	return t
}

// skillStep is S8 (slice 3 spec sections 3.4 and 4.2): write the embedded
// skill to ~/.agents/skills and each --skill-dir. It asks only when a file
// would be written. A failed write, or a target that is not a regular
// file or cannot be read, is reported, the run continues, and S9 exits 1.
// The one exception is --non-interactive without --skill or --skill-dir,
// which installs nothing by design and only reports such a target.
func (s *setupRun) skillStep(ctx context.Context) {
	body := skills.Skill()
	want := sha256Hex(body)
	roots := append([]string{s.e.defaultSkillRoot()}, s.o.skillDirs...)
	var targets []skillTarget
	seen := map[string]bool{}
	for _, r := range roots {
		p := skillPath(r)
		if seen[p] {
			continue
		}
		seen[p] = true
		targets = append(targets, s.classifySkill(p, want))
	}

	var pending int
	for _, t := range targets {
		if t.action == skillWrite || t.action == skillUpdate {
			pending++
		}
	}
	asked := s.o.skill || len(s.o.skillDirs) > 0
	confirmed := asked
	if pending > 0 && !confirmed && s.interactive() {
		confirmed = s.ask.ask(fmt.Sprintf("Install the agent skill to %s?", s.e.tilde(targets[0].path)), true)
		if ctx.Err() != nil {
			return
		}
	}

	changed := false
	for _, t := range targets {
		switch t.action {
		case skillCurrent:
			if i := s.st.skillRecord(t.path); i >= 0 && s.st.Skills[i].SHA256 != want {
				s.st.Skills[i].SHA256 = want
				changed = true
			}
			s.note("skill: %s is up to date", s.e.tilde(t.path))
		case skillEdited:
			s.note("skill: left %s: it was edited after setup wrote it", s.e.tilde(t.path))
		case skillForeign:
			s.note("skill: left %s: setup did not write it", s.e.tilde(t.path))
		case skillUnusable:
			if asked || s.interactive() {
				s.note("skill: cannot use %s: %v", s.e.tilde(t.path), t.err)
				s.skillFailed = true
			} else {
				s.note("skill: left %s: %v", s.e.tilde(t.path), t.err)
			}
		case skillWrite, skillUpdate:
			done := "installed"
			if t.action == skillUpdate {
				done = "updated"
			}
			switch {
			case !confirmed && s.o.dryRun && !s.o.nonInteractive:
				s.plan("skill: would ask before writing %s (default yes)", s.e.tilde(t.path))
			case !confirmed && t.action == skillUpdate:
				s.note("skill: %s is out of date; pass --skill to update it", s.e.tilde(t.path))
			case !confirmed:
				s.note("skill: not installed (pass --skill to install it to %s)", s.e.tilde(t.path))
			case s.o.dryRun:
				s.plan("skill: would write %s (mode %04o)", s.e.tilde(t.path), SkillMode)
			default:
				if err := privdir.WriteFile(t.path, body, SkillMode, false); err != nil {
					s.note("skill: writing %s failed: %v", s.e.tilde(t.path), err)
					s.skillFailed = true
					continue
				}
				s.st.recordSkill(t.path, want)
				changed = true
				s.note("skill: %s %s", done, s.e.tilde(t.path))
			}
		}
	}
	if changed {
		if err := s.saveState(); err != nil {
			s.note("skill: %v", err)
			s.skillFailed = true
		}
	}
}

// pluginSkillCopies returns the SKILL.md of each gh-run-tap plugin Claude
// Code has installed, from its installed_plugins.json. That file's format
// is undocumented, so a missing, oversized or unexpected file yields none.
func (e *Env) pluginSkillCopies() []string {
	dir := e.Getenv("CLAUDE_CONFIG_DIR")
	if !filepath.IsAbs(dir) {
		dir = filepath.Join(e.Home, ".claude")
	}
	f, err := os.OpenFile(filepath.Join(dir, "plugins", "installed_plugins.json"), os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil
	}
	defer f.Close()
	if fi, err := f.Stat(); err != nil || !fi.Mode().IsRegular() {
		return nil
	}
	b, err := io.ReadAll(io.LimitReader(f, MaxPluginIndexBytes+1))
	if err != nil || len(b) > MaxPluginIndexBytes {
		return nil
	}
	var idx struct {
		Plugins map[string][]struct {
			InstallPath string `json:"installPath"`
		} `json:"plugins"`
	}
	if json.Unmarshal(b, &idx) != nil {
		return nil
	}
	var out []string
	for key, entries := range idx.Plugins {
		if !strings.HasPrefix(key, skills.Name+"@") {
			continue
		}
		for _, en := range entries {
			if filepath.IsAbs(en.InstallPath) {
				out = append(out, filepath.Join(en.InstallPath, "skills", skills.Name, skills.FileName))
			}
		}
	}
	return out
}

// D9: the plugin copy or an installed copy exists and matches the
// embedded file. It is ok when a copy matches and only the plugin copy
// differs, and warns when no copy exists, none matches, a recorded copy is
// gone, or a copy outside the plugin differs. It never fails.
func (d *doctor) skill() Check {
	c := Check{ID: "D9", Name: "skill", Status: StatusOK}
	want := sha256Hex(skills.Skill())
	type candidate struct {
		path   string
		plugin bool
	}
	var cands []candidate
	seen := map[string]bool{}
	add := func(p string, plugin bool) {
		if !seen[p] {
			seen[p] = true
			cands = append(cands, candidate{p, plugin})
		}
	}
	for _, s := range d.st.Skills {
		add(s.Path, false)
	}
	add(skillPath(d.e.defaultSkillRoot()), false)
	plugins := d.e.pluginSkillCopies()
	for _, p := range plugins {
		add(p, true)
	}

	var match, differ, gone []string
	var pluginDiffers, installedDiffers bool
	for _, cp := range cands {
		sum, err := fileSHA256(cp.path)
		switch {
		case errors.Is(err, os.ErrNotExist):
			if d.st.skillRecord(cp.path) >= 0 {
				gone = append(gone, d.e.tilde(cp.path))
			}
		case err != nil:
			differ = append(differ, fmt.Sprintf("%s (%v)", d.e.tilde(cp.path), err))
			installedDiffers = installedDiffers || !cp.plugin
			pluginDiffers = pluginDiffers || cp.plugin
		case sum == want:
			match = append(match, d.e.tilde(cp.path))
		default:
			differ = append(differ, d.e.tilde(cp.path))
			installedDiffers = installedDiffers || !cp.plugin
			pluginDiffers = pluginDiffers || cp.plugin
		}
	}

	var parts []string
	if len(match) > 0 {
		parts = append(parts, "matches this build: "+strings.Join(match, ", "))
	}
	if len(differ) > 0 {
		parts = append(parts, "differs from this build: "+strings.Join(differ, ", "))
	}
	if len(gone) > 0 {
		parts = append(parts, "recorded but gone: "+strings.Join(gone, ", "))
	}
	var fixes []string
	switch {
	case len(match) == 0 && len(differ) == 0:
		c.Status = StatusWarn
		parts = append(parts, "no installed copy found")
		fixes = append(fixes, "run gh-run-tap setup --skill, or install the Claude Code plugin with /plugin install gh-run-tap@gh-run-tap")
	case installedDiffers || len(gone) > 0 || len(match) == 0:
		c.Status = StatusWarn
	}
	if installedDiffers {
		fixes = append(fixes, "gh-run-tap setup --skill updates a copy it wrote and leaves an edited one; delete an edited copy first to replace it")
	}
	switch {
	case pluginDiffers && c.Status == StatusOK:
		// Claude Code updates the plugin only when its version changes, so
		// the plugin's copy can come from another release than this binary.
		// An installed copy matches this binary, so that is not a problem.
		parts = append(parts, "the plugin's copy is from another release than this binary; Claude Code updates the plugin only when its version changes")
	case pluginDiffers:
		fixes = append(fixes, "the plugin and this binary are from different versions; update whichever is older")
	}
	// The no-copy fix above already names setup --skill.
	if len(gone) > 0 && (len(match) > 0 || len(differ) > 0) {
		fixes = append(fixes, "run gh-run-tap setup --skill to write it again")
	}
	c.Detail = strings.Join(parts, "; ")
	c.Fix = strings.Join(fixes, "; ")
	return c
}
