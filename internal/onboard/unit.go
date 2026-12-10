package onboard

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// Service names (slice 3 spec section 4.4).
const (
	Label    = "dev.bmcreations.gh-run-tap"
	UnitName = "gh-run-tap.service"
	// MaxAllowHosts caps the --allow-host values in a unit (section 10).
	MaxAllowHosts = 4
	// DefaultPort is serve's default.
	DefaultPort = 18470
)

// UnitSpec is what a rendered unit runs: serve with absolute paths. It
// holds no secret and no environment; the daemon finds the secret itself.
type UnitSpec struct {
	Binary  string
	Port    int
	LogFile string
	// Socket is passed as --socket only when set; empty means the
	// daemon's default, ~/.gh-run-tap/tap.sock.
	Socket string
	// GH is passed as --gh when set: the daemon polls GitHub through it
	// (slice 4 spec section 4.1). setup --no-reconcile leaves it empty.
	GH         string
	AllowHosts []string
}

// hostRE is a DNS name with an optional port, which is all a tunnel's Host
// header can be. Nothing else reaches a unit file.
var hostRE = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?(\.[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*(:[0-9]{1,5})?$`)

// ValidAllowHost reports whether h may go into a unit as --allow-host.
func ValidAllowHost(h string) bool { return len(h) <= 260 && hostRE.MatchString(h) }

func checkPath(name, p string) error {
	switch {
	case p == "":
		return fmt.Errorf("%s is empty", name)
	case !filepath.IsAbs(p):
		return fmt.Errorf("%s %q is not an absolute path", name, p)
	case strings.ContainsAny(p, "\x00\r\n"):
		return fmt.Errorf("%s holds a line break or NUL", name)
	}
	return nil
}

// Validate checks every value before it enters a unit file.
func (u UnitSpec) Validate() error {
	if err := checkPath("binary path", u.Binary); err != nil {
		return err
	}
	if err := checkPath("log file", u.LogFile); err != nil {
		return err
	}
	if u.Socket != "" {
		if err := checkPath("socket path", u.Socket); err != nil {
			return err
		}
	}
	if u.GH != "" {
		if err := checkPath("gh path", u.GH); err != nil {
			return err
		}
	}
	if u.Port < 1 || u.Port > 65535 {
		return fmt.Errorf("port %d is out of range", u.Port)
	}
	if len(u.AllowHosts) > MaxAllowHosts {
		return fmt.Errorf("%d allow-hosts; at most %d", len(u.AllowHosts), MaxAllowHosts)
	}
	for _, h := range u.AllowHosts {
		if !ValidAllowHost(h) {
			return fmt.Errorf("allow-host %q is not a host name", h)
		}
	}
	return nil
}

// Args is the unit's argv: <bin> serve --port N --log-file path
// [--socket path] [--gh path] [--allow-host h]...
func (u UnitSpec) Args() []string {
	a := []string{u.Binary, "serve", "--port", strconv.Itoa(u.Port), "--log-file", u.LogFile}
	if u.Socket != "" {
		a = append(a, "--socket", u.Socket)
	}
	if u.GH != "" {
		a = append(a, "--gh", u.GH)
	}
	for _, h := range u.AllowHosts {
		a = append(a, "--allow-host", h)
	}
	return a
}

// RenderPlist renders the LaunchAgent. Umask 63 is 077 in octal; a plist
// integer is decimal.
func RenderPlist(u UnitSpec) ([]byte, error) {
	if err := u.Validate(); err != nil {
		return nil, err
	}
	var b bytes.Buffer
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>` + Label + `</string>
	<key>ProgramArguments</key>
	<array>
`)
	for _, a := range u.Args() {
		b.WriteString("\t\t<string>")
		if err := xml.EscapeText(&b, []byte(a)); err != nil {
			return nil, err
		}
		b.WriteString("</string>\n")
	}
	b.WriteString(`	</array>
	<key>RunAtLoad</key>
	<true/>
	<key>KeepAlive</key>
	<true/>
	<key>ThrottleInterval</key>
	<integer>10</integer>
	<key>ExitTimeOut</key>
	<integer>30</integer>
	<key>Umask</key>
	<integer>63</integer>
</dict>
</plist>
`)
	return b.Bytes(), nil
}

// RenderSystemd renders the systemd user unit.
func RenderSystemd(u UnitSpec) ([]byte, error) {
	if err := u.Validate(); err != nil {
		return nil, err
	}
	words := make([]string, 0, len(u.Args()))
	for _, a := range u.Args() {
		words = append(words, systemdQuote(a))
	}
	return []byte(`[Unit]
Description=gh-run-tap webhook daemon

[Service]
ExecStart=` + strings.Join(words, " ") + `
Restart=on-failure
RestartSec=10
UMask=0077

[Install]
WantedBy=default.target
`), nil
}

// systemdPlain is what ExecStart takes unquoted with no specifier.
var systemdPlain = regexp.MustCompile(`^[A-Za-z0-9/._:+,=@-]+$`)

// systemdQuote quotes one ExecStart word: %, $, \ and " are escaped and the
// word is wrapped in double quotes when it holds anything else.
func systemdQuote(s string) string {
	if systemdPlain.MatchString(s) {
		return s
	}
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`, `%`, `%%`, `$`, `$$`)
	return `"` + r.Replace(s) + `"`
}

// unitBinary returns the program a rendered unit runs: the first
// ProgramArguments string of a plist, or the first ExecStart word.
func unitBinary(kind string, b []byte) (string, error) {
	args, err := unitArgs(kind, b)
	if err != nil {
		return "", err
	}
	return args[0], nil
}

// unitArgs returns a unit's argv: the ProgramArguments strings of a plist,
// or the words of the ExecStart line.
func unitArgs(kind string, b []byte) ([]string, error) {
	if kind == kindLaunchd {
		var p struct {
			Dict struct {
				Inner []byte `xml:",innerxml"`
			} `xml:"dict"`
		}
		if err := xml.Unmarshal(b, &p); err != nil {
			return nil, err
		}
		d := xml.NewDecoder(bytes.NewReader(p.Dict.Inner))
		wantArray := false
		for {
			tok, err := d.Token()
			if err != nil {
				return nil, errors.New("no ProgramArguments")
			}
			se, ok := tok.(xml.StartElement)
			if !ok {
				continue
			}
			switch {
			case se.Name.Local == "key":
				var k string
				d.DecodeElement(&k, &se)
				wantArray = k == "ProgramArguments"
			case wantArray && se.Name.Local == "array":
				var arr struct {
					Strings []string `xml:"string"`
				}
				if err := d.DecodeElement(&arr, &se); err != nil || len(arr.Strings) == 0 {
					return nil, errors.New("ProgramArguments is empty")
				}
				return arr.Strings, nil
			}
		}
	}
	for _, line := range strings.Split(string(b), "\n") {
		rest, ok := strings.CutPrefix(strings.TrimSpace(line), "ExecStart=")
		if !ok {
			continue
		}
		if words := systemdWords(rest); len(words) > 0 {
			return words, nil
		}
		return nil, errors.New("ExecStart is empty")
	}
	return nil, errors.New("no ExecStart line")
}

// systemdWords undoes systemdQuote on each word of an ExecStart.
func systemdWords(s string) []string {
	unspec := strings.NewReplacer("%%", "%", "$$", "$")
	var words []string
	for i := 0; i < len(s); {
		if s[i] == ' ' {
			i++
			continue
		}
		var b strings.Builder
		if s[i] != '"' {
			for ; i < len(s) && s[i] != ' '; i++ {
				b.WriteByte(s[i])
			}
			words = append(words, unspec.Replace(b.String()))
			continue
		}
		for i++; i < len(s); i++ {
			c := s[i]
			if c == '\\' && i+1 < len(s) {
				i++
				b.WriteByte(s[i])
				continue
			}
			if c == '"' {
				i++
				break
			}
			b.WriteByte(c)
		}
		words = append(words, unspec.Replace(b.String()))
	}
	return words
}
