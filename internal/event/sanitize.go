package event

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// Text caps from spec section 9.
const (
	WorkflowCap = 80
	BranchCap   = 80
	TitleCap    = 120
)

// Sanitize makes untrusted text safe to place in a channel tag, its
// attributes or a T3 message (spec section 4.4). Whitespace of any kind,
// newlines and line separators included, becomes a single space; other
// control and Unicode format characters (bidi controls among them) are
// removed; <, >, " and & become _. A value longer than limit runes is cut
// so that, with the trailing …, it is exactly limit runes long.
func Sanitize(s string, limit int) string {
	s = strings.ToValidUTF8(s, "�")
	var b strings.Builder
	b.Grow(len(s))
	space := false
	for _, r := range s {
		switch {
		case unicode.IsSpace(r) || unicode.In(r, unicode.Zl, unicode.Zp):
			space = true
			continue
		case unicode.IsControl(r) || unicode.In(r, unicode.Cf):
			continue
		case r == '<' || r == '>' || r == '"' || r == '&':
			r = '_'
		}
		if space && b.Len() > 0 {
			b.WriteByte(' ')
		}
		space = false
		b.WriteRune(r)
	}
	out := b.String()
	if limit <= 0 || utf8.RuneCountInString(out) <= limit {
		return out
	}
	runes := []rune(out)[:limit-1]
	return strings.TrimRight(string(runes), " ") + "…"
}
