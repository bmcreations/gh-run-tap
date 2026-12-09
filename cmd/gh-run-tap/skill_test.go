package main

import (
	"regexp"
	"strconv"
	"testing"

	"github.com/bmcreations/gh-run-tap/plugins/gh-run-tap/skills"
)

// B14: every wait exit code the skill names equals the constant in code,
// and the skill names every exit code wait can return besides usage,
// runtime errors and signals. Rows look like "| 4 | timeout: ... |".
func TestSkillExitCodes(t *testing.T) {
	want := map[string]int{
		"matched":     exitOK,
		"unreachable": exitUnreachable,
		"timeout":     exitTimeout,
		"red":         exitRed,
	}
	row := regexp.MustCompile(`(?m)^\| (\d+) \| ([a-z]+):`)
	got := map[string]int{}
	for _, m := range row.FindAllStringSubmatch(string(skills.Skill()), -1) {
		code, _ := strconv.Atoi(m[1])
		if _, dup := got[m[2]]; dup {
			t.Errorf("SKILL.md names %q twice", m[2])
		}
		got[m[2]] = code
	}
	if len(got) == 0 {
		t.Fatal("no exit code rows found in SKILL.md")
	}
	for k, code := range got {
		w, ok := want[k]
		switch {
		case !ok:
			t.Errorf("SKILL.md names exit %d as %q, which wait does not return", code, k)
		case w != code:
			t.Errorf("SKILL.md says %q is exit %d; the code says %d", k, code, w)
		}
	}
	for k, w := range want {
		if _, ok := got[k]; !ok {
			t.Errorf("SKILL.md does not name exit %d (%s)", w, k)
		}
	}
}
