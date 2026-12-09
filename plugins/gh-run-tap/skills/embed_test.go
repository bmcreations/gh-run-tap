package skills

import (
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"
)

// Limits from slice 3 spec sections 3.2 and 3.3, and the Agent Skills
// specification for name and compatibility.
const (
	maxDescription   = 1024
	maxCompatibility = 500
	maxLines         = 120
	maxBytes         = 6 << 10
)

var nameRE = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)

// B14: the binary embeds the plugin's file byte for byte.
func TestEmbeddedMatchesPluginFile(t *testing.T) {
	disk, err := os.ReadFile(filepath.Join(Name, FileName))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(disk, Skill()) {
		t.Error("embedded SKILL.md differs from the plugin file; rebuild")
	}
}

// B14: name, description and size limits.
func TestSkillFrontmatterAndSize(t *testing.T) {
	b := Skill()
	f, body, err := Frontmatter(b)
	if err != nil {
		t.Fatal(err)
	}
	if f["name"] != Name {
		t.Errorf("name = %q, want the directory name %q", f["name"], Name)
	}
	if !nameRE.MatchString(f["name"]) || len(f["name"]) > 64 {
		t.Errorf("name %q is not 1 to 64 characters of a-z, 0-9 and single hyphens", f["name"])
	}
	if n := utf8.RuneCountInString(f["description"]); n == 0 || n > maxDescription {
		t.Errorf("description is %d characters folded, want 1 to %d", n, maxDescription)
	}
	if f["license"] != "MIT" {
		t.Errorf("license = %q", f["license"])
	}
	if n := utf8.RuneCountInString(f["compatibility"]); n == 0 || n > maxCompatibility {
		t.Errorf("compatibility is %d characters, want 1 to %d", n, maxCompatibility)
	}
	for k := range f {
		switch k {
		case "name", "description", "license", "compatibility":
		default:
			t.Errorf("frontmatter field %q is outside the portable subset", k)
		}
	}
	// The whole file, frontmatter included, stays under both limits.
	if n := strings.Count(string(b), "\n"); n > maxLines {
		t.Errorf("SKILL.md is %d lines, want at most %d", n, maxLines)
	}
	if len(b) > maxBytes {
		t.Errorf("SKILL.md is %d bytes, want at most %d", len(b), maxBytes)
	}
	if strings.TrimSpace(body) == "" {
		t.Error("empty body")
	}
}

func TestFrontmatter(t *testing.T) {
	f, body, err := Frontmatter([]byte("---\nname: x\ndescription: >-\n  one\n  two\nlicense: MIT\n---\nbody\n"))
	if err != nil {
		t.Fatal(err)
	}
	if f["name"] != "x" || f["description"] != "one two" || f["license"] != "MIT" || body != "body\n" {
		t.Errorf("fields %q body %q", f, body)
	}
	for _, bad := range []string{"name: x\n", "---\nname: x\n", "---\nname x\n---\n", "---\nname: x\nname: y\n---\n"} {
		if _, _, err := Frontmatter([]byte(bad)); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}
