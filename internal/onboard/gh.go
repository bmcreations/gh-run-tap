package onboard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
)

// GitHub limits (slice 3 spec sections 4.6 and 10).
const (
	// GHTimeout bounds each gh run; sysexec then gives it WaitDelay
	// between SIGTERM and SIGKILL.
	GHTimeout = 20 * time.Second
	// GHHost is passed on every gh call, so a GH_HOST pointing at another
	// server never receives the secret.
	GHHost = "github.com"
	// MaxTargets is how many --repo and --org one setup run takes.
	MaxTargets = 10
	// HookPageSize and HookPages bound the hook list: 300 hooks.
	HookPageSize = 100
	HookPages    = 3
	// PingPoll and PingWait are the verify wait: every 1 s, 30 s at most,
	// probes included.
	PingPoll = time.Second
	PingWait = 30 * time.Second
	// MaxGitHubText cuts a GitHub error message.
	MaxGitHubText = 200
)

// hookScope names a hook's owner kind in the state file.
const (
	scopeRepo = "repo"
	scopeOrg  = "org"
)

// target is one repository or organization a hook goes on.
type target struct {
	scope, name string
}

func (t target) api() string {
	if t.scope == scopeOrg {
		return "orgs/" + t.name
	}
	return "repos/" + t.name
}

func (t target) String() string { return t.api() }

// validTarget applies event.ValidRepo or the owner rule, and refuses a
// segment of dots, which would climb out of the API path.
func validTarget(t target) bool {
	for _, seg := range strings.Split(t.name, "/") {
		if strings.Trim(seg, ".") == "" {
			return false
		}
	}
	if t.scope == scopeOrg {
		return event.ValidOwner(t.name)
	}
	return event.ValidRepo(t.name)
}

// parseTarget reads what a person typed at the target prompt: owner/name
// is a repository, a bare name an organization.
func parseTarget(s string) (target, bool) {
	t := target{scope: scopeOrg, name: s}
	if strings.Contains(s, "/") {
		t.scope = scopeRepo
	}
	return t, validTarget(t)
}

// gh runs gh api calls. Their output is parsed in memory and never logged:
// a hook list holds URLs that can be credentials.
type gh struct {
	e    *Env
	path string
}

// ghReply is one API reply: the HTTP status and the body.
type ghReply struct {
	status int
	body   []byte
}

func (r ghReply) ok() bool { return r.status >= 200 && r.status < 300 }

// ghCmd is the argv of one call. --include puts the HTTP status line on
// stdout, so a 404 or 422 is read from the status and not from gh's
// wording on stderr.
func (g gh) cmd(method, path string, body []byte) sysexec.Cmd {
	args := []string{"api", "--hostname", GHHost, "--method", method, "--include", path}
	if body != nil {
		args = append(args, "--input", "-")
	}
	return sysexec.Cmd{Path: g.path, Args: args, Stdin: body}
}

// call makes one attempt. The timeout hangs off a context a signal does
// not cancel, so a rollback delete after SIGINT still runs.
func (g gh) call(ctx context.Context, method, path string, body []byte) (ghReply, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), GHTimeout)
	defer cancel()
	res, err := g.e.Runner.Run(ctx, g.cmd(method, path, body))
	if errors.Is(err, context.DeadlineExceeded) {
		return ghReply{}, fmt.Errorf("gh did not finish within %v", GHTimeout)
	}
	if err != nil {
		return ghReply{}, fmt.Errorf("running gh: %v", err)
	}
	if r, ok := parseInclude(res.Stdout); ok {
		return r, nil
	}
	if m := ghStatusRE.FindSubmatch(res.Stderr); m != nil {
		n, _ := strconv.Atoi(string(m[1]))
		return ghReply{status: n}, nil
	}
	if res.ExitCode != 0 {
		return ghReply{}, fmt.Errorf("gh exited %d: %s", res.ExitCode, firstLine(res.Stderr))
	}
	return ghReply{}, errors.New("gh printed no HTTP status")
}

var (
	ghStatusLine = regexp.MustCompile(`^HTTP/[0-9.]+ ([0-9]{3})`)
	ghStatusRE   = regexp.MustCompile(`\(HTTP ([0-9]{3})\)`)
)

// parseInclude splits gh api --include output into the status and body.
func parseInclude(out []byte) (ghReply, bool) {
	m := ghStatusLine.FindSubmatch(out)
	if m == nil {
		return ghReply{}, false
	}
	n, _ := strconv.Atoi(string(m[1]))
	r := ghReply{status: n}
	for _, sep := range [][]byte{[]byte("\r\n\r\n"), []byte("\n\n")} {
		if i := bytes.Index(out, sep); i >= 0 {
			r.body = out[i+len(sep):]
			return r, true
		}
	}
	return r, true
}

func firstLine(b []byte) string {
	s, _, _ := strings.Cut(string(b), "\n")
	return event.Sanitize(s, MaxGitHubText)
}

// message is GitHub's error message from a reply body, followed by the
// message of each errors[] entry (a 422 names the failed field there),
// sanitized, cut to MaxGitHubText as a whole and with a smee URL redacted.
func (r ghReply) message(publicURL string) string {
	var v struct {
		Message string            `json:"message"`
		Errors  []json.RawMessage `json:"errors"`
	}
	if json.Unmarshal(r.body, &v) != nil || v.Message == "" {
		return "no message"
	}
	parts := []string{v.Message}
	for _, raw := range v.Errors {
		// An entry is an object with a message, or a bare string.
		var e struct {
			Message string `json:"message"`
		}
		var str string
		switch {
		case json.Unmarshal(raw, &e) == nil && e.Message != "":
			parts = append(parts, e.Message)
		case json.Unmarshal(raw, &str) == nil && str != "":
			parts = append(parts, str)
		}
	}
	return event.Sanitize(redactURL(strings.Join(parts, ": "), publicURL), MaxGitHubText)
}

// hook is the part of a GitHub hook setup reads.
type hook struct {
	ID     int64    `json:"id"`
	Active bool     `json:"active"`
	Events []string `json:"events"`
	Config struct {
		URL         string `json:"url"`
		ContentType string `json:"content_type"`
	} `json:"config"`
}

// adoptable reports whether h already does what setup's hook would: it is
// active, posts JSON to publicURL and includes workflow_run.
func (h hook) adoptable(publicURL string) bool {
	return h.ID > 0 && h.Active && h.Config.ContentType == "json" && sameURL(h.Config.URL, publicURL) && h.workflowRun()
}

func (h hook) workflowRun() bool {
	for _, e := range h.Events {
		if e == "workflow_run" || e == "*" {
			return true
		}
	}
	return false
}

// problems lists why h is not adoptable at publicURL, one phrase each.
func (h hook) problems(publicURL string) []string {
	var bad []string
	if !sameURL(h.Config.URL, publicURL) {
		bad = append(bad, "posts to another URL than "+displayURL(publicURL))
	}
	if !h.Active {
		bad = append(bad, "is inactive")
	}
	if h.Config.ContentType != "json" {
		bad = append(bad, "does not send JSON")
	}
	if !h.workflowRun() {
		bad = append(bad, "does not include workflow_run")
	}
	return bad
}

// onlyInactive reports whether reactivating h would make it adoptable.
func (h hook) onlyInactive(publicURL string) bool {
	h.Active = true
	return h.adoptable(publicURL)
}

// hookBody is the create body of section 4.6, field for field.
type hookBody struct {
	Name   string     `json:"name"`
	Active bool       `json:"active"`
	Events []string   `json:"events"`
	Config hookConfig `json:"config"`
}

type hookConfig struct {
	URL         string `json:"url"`
	ContentType string `json:"content_type"`
	Secret      string `json:"secret"`
	InsecureSSL string `json:"insecure_ssl"`
}

// createBody encodes without HTML escaping, so the dry-run plan shows
// <redacted> as written.
func createBody(publicURL, secret string) []byte {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	enc.Encode(hookBody{
		Name: "web", Active: true, Events: []string{"workflow_run"},
		Config: hookConfig{URL: publicURL, ContentType: "json", Secret: secret, InsecureSSL: "0"},
	})
	return bytes.TrimSuffix(b.Bytes(), []byte("\n"))
}

// planBody is the create body with the secret shown as <redacted> and a
// smee URL redacted, for --dry-run.
func planBody(publicURL string) string {
	return string(createBody(displayURL(publicURL), "<redacted>"))
}

// planCmd prints a gh call as an argv list, with its stdin when it has one.
func planCmd(c sysexec.Cmd, stdin string) string {
	s := describe(c)
	if stdin != "" {
		s += " with stdin " + stdin
	}
	return s
}

// permissionHelp is what a 404 prints (section 4.6).
func permissionHelp(t target) string {
	need := `the fine-grained "Webhooks" repository permission (write), or the classic write:repo_hook or repo scope`
	if t.scope == scopeOrg {
		need = `an organization owner with the "Webhooks" organization permission, or the classic admin:org_hook scope`
	}
	scope := "write:repo_hook"
	if t.scope == scopeOrg {
		scope = "admin:org_hook"
	}
	return fmt.Sprintf("%s was not found, or the gh token cannot manage its hooks. It needs %s. To add the classic scope, run: gh auth refresh --hostname %s --scopes %s", t, need, GHHost, scope)
}

// listHooks reads up to HookPages pages of t's hooks. A full last page
// fails: with more hooks unread, setup cannot rule out a duplicate.
func (g gh) listHooks(ctx context.Context, t target, publicURL string) ([]hook, error) {
	var all []hook
	for page := 1; page <= HookPages; page++ {
		// call outlives a signal, so check between pages.
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		r, err := g.call(ctx, "GET", listPath(t, page), nil)
		if err != nil {
			return nil, err
		}
		if r.status == 404 {
			return nil, errors.New(permissionHelp(t))
		}
		if !r.ok() {
			return nil, fmt.Errorf("listing hooks: HTTP %d: %s", r.status, r.message(publicURL))
		}
		var hs []hook
		if err := json.Unmarshal(r.body, &hs); err != nil {
			return nil, errors.New("listing hooks: the reply is not a hook list")
		}
		all = append(all, hs...)
		if len(hs) < HookPageSize {
			return all, nil
		}
	}
	return nil, fmt.Errorf("%s has more than %d hooks; setup cannot rule out a duplicate and creates none", t, HookPages*HookPageSize)
}

func listPath(t target, page int) string {
	return fmt.Sprintf("%s/hooks?per_page=%d&page=%d", t.api(), HookPageSize, page)
}

func hookPath(t target, id int64) string { return fmt.Sprintf("%s/hooks/%d", t.api(), id) }

// deleteHint is the command a person runs to delete one hook by hand.
func deleteHint(t target, id int64) string {
	return fmt.Sprintf("gh api --hostname %s --method DELETE %s", GHHost, hookPath(t, id))
}

// reactivateHint is the command that turns hook id back on. setup only
// prints it: the hook is not one setup created.
func reactivateHint(t target, id int64) string {
	return fmt.Sprintf("gh api --hostname %s --method PATCH %s -F active=true", GHHost, hookPath(t, id))
}

// refusedError is a 422 on create. GitHub sends it for a hook on a URL an
// inactive hook already holds; its other causes are not documented.
type refusedError struct{ msg string }

func (e refusedError) Error() string { return "GitHub refused the hook (HTTP 422): " + e.msg }

// refusedHint names the hooks in hs that post workflow_run to publicURL
// but are not adoptable, the likely cause of a 422, with the commands that
// fix each. It is empty when there are none.
func refusedHint(t target, publicURL string, hs []hook) string {
	var out []string
	for _, h := range hs {
		if h.ID <= 0 || !sameURL(h.Config.URL, publicURL) || !h.workflowRun() || h.adoptable(publicURL) {
			continue
		}
		head := fmt.Sprintf("hook %d already posts workflow_run to %s but %s", h.ID, displayURL(publicURL), strings.Join(h.problems(publicURL), ", "))
		if h.onlyInactive(publicURL) {
			out = append(out, fmt.Sprintf("%s: reactivate it with %s and run setup again to adopt it, or delete it with %s and run setup again to create one",
				head, reactivateHint(t, h.ID), deleteHint(t, h.ID)))
			continue
		}
		out = append(out, fmt.Sprintf("%s: delete it with %s and run setup again to create one", head, deleteHint(t, h.ID)))
	}
	return strings.Join(out, "; ")
}

// classify picks the hook to adopt: the lowest id among adoptable hooks.
// others are the remaining adoptable ones, and unusable the hooks with
// this URL and workflow_run that are inactive or not JSON; both are
// reported and left alone.
func classify(hs []hook, publicURL string) (adopt int64, others, unusable []int64) {
	for _, h := range hs {
		if h.ID <= 0 || !sameURL(h.Config.URL, publicURL) || !h.workflowRun() {
			continue
		}
		if !h.adoptable(publicURL) {
			unusable = append(unusable, h.ID)
			continue
		}
		switch {
		case adopt == 0:
			adopt = h.ID
		case h.ID < adopt:
			others = append(others, adopt)
			adopt = h.ID
		default:
			others = append(others, h.ID)
		}
	}
	return adopt, others, unusable
}

// createHook posts the body and reads only the new hook's id.
func (g gh) createHook(ctx context.Context, t target, publicURL, secret string) (int64, error) {
	r, err := g.call(ctx, "POST", t.api()+"/hooks", createBody(publicURL, secret))
	if err != nil {
		return 0, err
	}
	switch {
	case r.status == 404:
		return 0, errors.New(permissionHelp(t))
	case r.status == 422:
		return 0, refusedError{r.message(publicURL)}
	case !r.ok():
		return 0, fmt.Errorf("creating the hook: HTTP %d: %s", r.status, r.message(publicURL))
	}
	var v struct {
		ID int64 `json:"id"`
	}
	if json.Unmarshal(r.body, &v) != nil || v.ID <= 0 {
		return 0, errors.New("GitHub's reply holds no hook id")
	}
	return v.ID, nil
}

// errHookNotFound is a 404 on a hook delete. GitHub sends it both for a
// hook that is gone and for a token that cannot manage the target's hooks.
var errHookNotFound = errors.New("HTTP 404: the hook is gone, or the gh token cannot manage it")

// deleteHook removes a hook. A 404 is errHookNotFound.
func (g gh) deleteHook(ctx context.Context, t target, id int64, publicURL string) error {
	r, err := g.call(ctx, "DELETE", hookPath(t, id), nil)
	if err != nil {
		return err
	}
	switch {
	case r.status == 404:
		return errHookNotFound
	case !r.ok():
		return fmt.Errorf("HTTP %d: %s", r.status, r.message(publicURL))
	}
	return nil
}

// hookGone settles a 404 on a delete: the hook is gone only when the
// target's hook list reads and does not hold id. A list that fails, such
// as a 404 for a token without hook permission, is an error.
func (g gh) hookGone(ctx context.Context, t target, id int64, publicURL string) error {
	hs, err := g.listHooks(ctx, t, publicURL)
	if err != nil {
		return fmt.Errorf("the delete got HTTP 404 and the hook list failed: %v", err)
	}
	for _, h := range hs {
		if h.ID == id {
			return errors.New("the delete got HTTP 404 but the hook is still listed")
		}
	}
	return nil
}

// ghPath finds gh on PATH.
func ghPath(e *Env) (string, error) {
	p, err := e.LookPath("gh")
	if err != nil {
		return "", errors.New("gh is not on PATH; install the GitHub CLI and run gh auth login --hostname " + GHHost)
	}
	if !filepath.IsAbs(p) {
		return "", fmt.Errorf("gh resolved to %s, which is not an absolute path", p)
	}
	return p, nil
}

// authOK runs gh auth status --hostname github.com.
func (g gh) authOK(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), GHTimeout)
	defer cancel()
	res, err := g.e.Runner.Run(ctx, sysexec.Cmd{Path: g.path, Args: []string{"auth", "status", "--hostname", GHHost}})
	if err != nil {
		return fmt.Errorf("gh auth status did not finish: %v", err)
	}
	if res.ExitCode != 0 {
		return fmt.Errorf("gh is not logged in to %s; run gh auth login --hostname %s", GHHost, GHHost)
	}
	return nil
}
