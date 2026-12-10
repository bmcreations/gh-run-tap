// Package skills embeds the gh-run-tap agent skill, so the binary carries
// the same file the plugin ships (slice 3 spec section 3.1, choice 11.6).
// go:embed cannot reach outside its package directory, so this file sits
// beside the skill.
package skills

import (
	_ "embed"
	"errors"
	"strings"
)

// Name is the skill's name and the directory that holds its SKILL.md.
const Name = "gh-run-tap"

// FileName is the skill file inside its directory.
const FileName = "SKILL.md"

//go:embed gh-run-tap/SKILL.md
var skill string

// Skill returns a copy of the embedded SKILL.md.
func Skill() []byte { return []byte(skill) }

// Frontmatter splits a SKILL.md into its frontmatter fields and its body.
// It reads the subset the skill uses: "key: value" lines and folded
// scalars ("key: >-" followed by indented lines, joined with spaces).
func Frontmatter(b []byte) (fields map[string]string, body string, err error) {
	s := string(b)
	if !strings.HasPrefix(s, "---\n") {
		return nil, "", errors.New("no frontmatter: the file does not start with ---")
	}
	rest := s[len("---\n"):]
	end := strings.Index(rest, "\n---\n")
	if end < 0 {
		return nil, "", errors.New("frontmatter has no closing ---")
	}
	head, body := rest[:end], rest[end+len("\n---\n"):]
	fields = map[string]string{}
	var key string
	var folded []string
	flush := func() {
		if key != "" && folded != nil {
			fields[key] = strings.Join(folded, " ")
		}
		key, folded = "", nil
	}
	for _, line := range strings.Split(head, "\n") {
		if folded != nil && strings.HasPrefix(line, "  ") {
			folded = append(folded, strings.TrimSpace(line))
			continue
		}
		flush()
		k, v, ok := strings.Cut(line, ":")
		if !ok || k == "" || strings.HasPrefix(k, " ") {
			return nil, "", errors.New("frontmatter line is not key: value: " + line)
		}
		if _, dup := fields[k]; dup {
			return nil, "", errors.New("frontmatter repeats " + k)
		}
		v = strings.TrimSpace(v)
		if v == ">-" || v == ">" {
			key, folded = k, []string{}
			continue
		}
		fields[k] = v
	}
	flush()
	return fields, body, nil
}
