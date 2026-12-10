// Package ghapi runs `gh api` calls through sysexec and reads the reply
// that --include prints: the HTTP status line, the headers and the body.
// setup, doctor and uninstall use it for webhooks (slice 3 spec section
// 4.6), and the daemon's reconciler for its polls (slice 4 spec section
// 4.1). It never runs a shell and never logs what gh prints.
package ghapi

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/textproto"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
)

// Host is passed on every call, so a GH_HOST pointing at another server
// never receives a request.
const Host = "github.com"

// Request is one API call.
type Request struct {
	Method string
	// Path is the API path, such as repos/o/r/actions/runs/1. It is
	// built by the caller from validated parts.
	Path string
	// Body, when non-nil, is sent on stdin with --input -.
	Body []byte
	// JQ, when set, is passed as --jq so gh prints the projection
	// instead of the whole body.
	JQ string
	// Headers are passed as -H values, such as `If-None-Match: "abc"`.
	Headers []string
}

// Args returns the argv after gh's path:
//
//	api --hostname github.com --method M --include [--jq J] [-H h]... path [--input -]
func Args(r Request) []string {
	args := []string{"api", "--hostname", Host, "--method", r.Method, "--include"}
	if r.JQ != "" {
		args = append(args, "--jq", r.JQ)
	}
	for _, h := range r.Headers {
		args = append(args, "-H", h)
	}
	args = append(args, r.Path)
	if r.Body != nil {
		args = append(args, "--input", "-")
	}
	return args
}

// Client runs calls with one gh binary.
type Client struct {
	Runner sysexec.Runner
	// Path is gh's absolute path.
	Path string
	// Env is the child's environment. nil inherits this process's
	// environment (sysexec still drops the webhook secret); the
	// reconciler passes Env's allowlist instead.
	Env []string
	// MaxStdout, when positive, is the most stdout a reply may hold; more
	// fails the call with ErrTooLarge.
	MaxStdout int
}

// Cmd is the sysexec command for r.
func (c Client) Cmd(r Request) sysexec.Cmd {
	return sysexec.Cmd{Path: c.Path, Args: Args(r), Stdin: r.Body, Env: c.Env, MaxStdout: c.MaxStdout}
}

// Reply is one API reply.
type Reply struct {
	// Status is the HTTP status. A 304 exits 1, so Status, not ExitCode,
	// says whether the call worked.
	Status int
	// Header holds the reply headers, canonicalized, so Get is
	// case-insensitive. It is empty when the status came from stderr.
	Header http.Header
	Body   []byte
	// ExitCode and Stderr are what gh left behind, for log lines.
	ExitCode int
	Stderr   []byte
}

// OK reports a 2xx status.
func (r Reply) OK() bool { return r.Status >= 200 && r.Status < 300 }

// ErrTooLarge is returned when stdout passed Client.MaxStdout.
var ErrTooLarge = errors.New("gh printed more than the output limit")

// NoStatusError is returned when gh printed no HTTP status on stdout or
// stderr: it could not reach GitHub, or failed before a request.
type NoStatusError struct {
	ExitCode int
	Stderr   []byte
}

func (e *NoStatusError) Error() string {
	if e.ExitCode != 0 {
		return fmt.Sprintf("gh exited %d: %s", e.ExitCode, FirstLine(e.Stderr, MaxText))
	}
	return "gh printed no HTTP status"
}

// MaxText cuts a line of gh's output before it reaches a message.
const MaxText = 200

// Do runs r once under ctx, which bounds the call: when it ends the
// process group is killed and Do returns ctx.Err(). The status is read
// from the --include status line first, then from gh's "(HTTP NNN)" on
// stderr; with neither, the error is a *NoStatusError.
func (c Client) Do(ctx context.Context, r Request) (Reply, error) {
	res, err := c.Runner.Run(ctx, c.Cmd(r))
	if ctx.Err() != nil {
		return Reply{}, ctx.Err()
	}
	if err != nil {
		return Reply{}, fmt.Errorf("running gh: %w", err)
	}
	if c.MaxStdout > 0 && len(res.Stdout) > c.MaxStdout {
		return Reply{ExitCode: res.ExitCode, Stderr: res.Stderr}, ErrTooLarge
	}
	if rep, ok := Parse(res.Stdout); ok {
		rep.ExitCode, rep.Stderr = res.ExitCode, res.Stderr
		return rep, nil
	}
	if m := stderrStatus.FindSubmatch(res.Stderr); m != nil {
		n, _ := strconv.Atoi(string(m[1]))
		return Reply{Status: n, Header: http.Header{}, ExitCode: res.ExitCode, Stderr: res.Stderr}, nil
	}
	return Reply{}, &NoStatusError{ExitCode: res.ExitCode, Stderr: res.Stderr}
}

var (
	statusLine   = regexp.MustCompile(`^HTTP/[0-9.]+ ([0-9]{3})`)
	stderrStatus = regexp.MustCompile(`\(HTTP ([0-9]{3})\)`)
)

// Parse splits gh api --include output into the status, the headers and
// the body. It reports false when out does not start with a status line.
func Parse(out []byte) (Reply, bool) {
	m := statusLine.FindSubmatch(out)
	if m == nil {
		return Reply{}, false
	}
	n, _ := strconv.Atoi(string(m[1]))
	rep := Reply{Status: n, Header: http.Header{}}
	head := out
	for _, sep := range [][]byte{[]byte("\r\n\r\n"), []byte("\n\n")} {
		if i := bytes.Index(out, sep); i >= 0 {
			head, rep.Body = out[:i], out[i+len(sep):]
			break
		}
	}
	sc := bufio.NewScanner(bytes.NewReader(head))
	sc.Buffer(make([]byte, 0, 4096), len(head)+1)
	sc.Scan() // the status line
	for sc.Scan() {
		k, v, ok := strings.Cut(strings.TrimRight(sc.Text(), "\r"), ":")
		if !ok {
			continue
		}
		rep.Header.Add(textproto.CanonicalMIMEHeaderKey(strings.TrimSpace(k)), strings.TrimSpace(v))
	}
	return rep, true
}

// FirstLine is the first line of b, sanitized and cut to at most limit
// bytes on a rune boundary, ending in "…" when cut.
func FirstLine(b []byte, limit int) string {
	s, _, _ := strings.Cut(string(b), "\n")
	s = event.Sanitize(s, 0)
	if limit <= 0 || len(s) <= limit {
		return s
	}
	const more = "…"
	n := max(limit-len(more), 0)
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return strings.TrimRight(s[:n], " ") + more
}

// Environment allowlist for a gh child (slice 4 spec section 4.1).
var (
	passEnv = []string{
		"HOME", "USER", "LOGNAME", "PATH", "TMPDIR",
		"XDG_CONFIG_HOME", "XDG_STATE_HOME", "XDG_DATA_HOME", "XDG_RUNTIME_DIR",
		"GH_CONFIG_DIR", "GH_TOKEN", "GITHUB_TOKEN",
		"HTTPS_PROXY", "HTTP_PROXY", "NO_PROXY", "SSL_CERT_FILE", "SSL_CERT_DIR",
		"DBUS_SESSION_BUS_ADDRESS",
	}
	forcedEnv = []string{
		"GH_PROMPT_DISABLED=1", "GH_NO_UPDATE_NOTIFIER=1", "GH_SPINNER_DISABLED=1",
		"GH_TELEMETRY=false", "NO_COLOR=1",
	}
)

// Env builds a gh child's environment from environ (os.Environ's form):
// the allowlisted variables that are set, then the forced ones. Anything
// else, GH_RUN_TAP_SECRET, GH_DEBUG, GH_HOST and GH_ENTERPRISE_TOKEN
// among it, is left out. The result is never nil, since a nil Env would
// inherit everything.
func Env(environ []string) []string {
	have := map[string]string{}
	for _, kv := range environ {
		if k, v, ok := strings.Cut(kv, "="); ok {
			if _, seen := have[k]; !seen {
				have[k] = v
			}
		}
	}
	out := make([]string, 0, len(passEnv)+len(forcedEnv))
	for _, k := range passEnv {
		if v, ok := have[k]; ok {
			out = append(out, k+"="+v)
		}
	}
	return append(out, forcedEnv...)
}
