package onboard

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

const hookURL = "https://hooks.example.com/webhook"

// withURL returns a harness on linux after setup saved hookURL and started
// the daemon.
func withURL(t *testing.T) *harness {
	t.Helper()
	h := newHarness(t, "linux")
	if code := h.setup("--non-interactive", "--public-url", hookURL); code != ExitOK {
		t.Fatalf("setup: exit %d\n%s", code, h.stderr)
	}
	h.stdout.Reset()
	h.stderr.Reset()
	h.sys.reset()
	return h
}

// ghAPI returns the gh api calls with method.
func (h *harness) ghAPI(method string) []call {
	var out []call
	for _, c := range h.sys.calls() {
		if c.cmd.Path == ghBin && len(c.cmd.Args) > 4 && c.cmd.Args[0] == "api" && c.cmd.Args[4] == method {
			out = append(out, c)
		}
	}
	return out
}

func (h *harness) output() string { return h.stdout.String() + h.stderr.String() }

func TestParsePublicURL(t *testing.T) {
	for in, want := range map[string]string{
		"https://Hooks.Example.com/webhook":          "https://hooks.example.com/webhook",
		"https://hooks.example.com:443/webhook":      "https://hooks.example.com/webhook",
		"https://hooks.example.com:8443/webhook":     "https://hooks.example.com:8443/webhook",
		"https://box.tail1234.ts.net:10000/webhook":  "https://box.tail1234.ts.net:10000/webhook",
		"https://smee.io/AbC_d-1":                    "https://smee.io/AbC_d-1",
		"https://abc.trycloudflare.com:8443/webhook": "https://abc.trycloudflare.com:8443/webhook",
	} {
		got, err := parsePublicURL(in)
		if err != nil || got != want {
			t.Errorf("%s = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, in := range []string{
		"",
		"http://hooks.example.com/webhook",
		"https://hooks.example.com/",
		"https://hooks.example.com/webhook/",
		"https://hooks.example.com/hook",
		"https://hooks.example.com/webhook?x=1",
		"https://hooks.example.com/webhook#f",
		"https://u:p@hooks.example.com/webhook",
		"https://127.0.0.1/webhook",
		"https://[::1]/webhook",
		"https://localhost/webhook",
		"https://intranet/webhook",
		"https://hooks.example.com:8080/webhook",
		"https://hooks.example.com/web hook",
		"https://smee.io/",
		"https://smee.io/a/b",
		"https://smee.io:8443/Chan",
		"https://smee.io:443/Chan",
		"https://hooks.example.com/" + strings.Repeat("a", MaxPublicURL),
	} {
		if got, err := parsePublicURL(in); err == nil {
			t.Errorf("%q accepted as %q", in, got)
		}
	}
}

// A port does not hide a smee or trial host from the checks, while the
// allow-host keeps the port a client puts in Host.
func TestPublicURLPorts(t *testing.T) {
	trial := "https://abc.trycloudflare.com:8443/webhook"
	if !isTrial(trial) || isSmee(trial) || allowHostFor(trial) != "abc.trycloudflare.com:8443" {
		t.Errorf("%s: trial %v, smee %v, allow-host %q", trial, isTrial(trial), isSmee(trial), allowHostFor(trial))
	}
	smee := "https://smee.io:8443/Chan"
	if !isTrial(smee) || !isSmee(smee) || allowHostFor(smee) != "" {
		t.Errorf("%s: trial %v, smee %v, allow-host %q", smee, isTrial(smee), isSmee(smee), allowHostFor(smee))
	}
	if got := displayURL(smee); got != smeeRedacted {
		t.Errorf("displayURL = %q", got)
	}
	if got := redactURL("bad url "+smee+" and smee.io:8443/Chan", smee); strings.Contains(got, "Chan") {
		t.Errorf("redactURL = %q", got)
	}
}

// A smee URL with a port is refused without echoing the channel, and one
// saved by an earlier build stays redacted in the setup summary, the
// dry-run plan and doctor.
func TestSmeeURLWithPort(t *testing.T) {
	smee := "https://smee.io:8443/PrivateChannel42"
	h := newHarness(t, "linux")
	h.leakURL = "PrivateChannel42"
	if code := h.setup("--non-interactive", "--public-url", smee); code == ExitOK {
		t.Fatalf("accepted %s\n%s", smee, h.output())
	}

	h = withURL(t)
	h.leakURL = "PrivateChannel42"
	st := h.state()
	st.PublicURL = smee
	if err := writeState(h.statePath(), st); err != nil {
		t.Fatal(err)
	}
	if code := h.setup("--non-interactive", "--repo", "o/r"); code != ExitUsage {
		t.Errorf("setup: exit %d\n%s", code, h.output())
	}
	if !strings.Contains(h.output(), smeeRedacted+" is a trial URL") {
		t.Errorf("trial check missed the port:\n%s", h.output())
	}
	h.stdout.Reset()
	h.stderr.Reset()
	if code := h.setup("--dry-run", "--repo", "o/r"); code != ExitOK {
		t.Fatalf("dry run: exit %d\n%s", code, h.output())
	}
	for _, w := range []string{smeeRedacted + " (saved)", `"url":"` + smeeRedacted + `"`} {
		if !strings.Contains(h.output(), w) {
			t.Errorf("want %q in:\n%s", w, h.output())
		}
	}
	for _, c := range h.sys.calls() {
		if c.cmd.Path == ghBin && len(c.cmd.Args) > 6 && c.cmd.Args[4] == "GET" {
			continue
		}
		if mutating(c.cmd) {
			t.Errorf("dry run ran %s", c)
		}
	}
	h.stdout.Reset()
	h.stderr.Reset()
	// D8 refuses the saved URL without printing it.
	wantStatus(t, h.report(), "D8", StatusFail, "a smee.io URL may not name a port")
	h.doctor()
	if strings.Contains(h.output(), "smee.io:8443") {
		t.Errorf("doctor:\n%s", h.output())
	}
}

func TestSetupPublicURL(t *testing.T) {
	h := withURL(t)
	st := h.state()
	if st.PublicURL != hookURL || !reflect.DeepEqual(st.AllowHosts, []string{"hooks.example.com"}) {
		t.Errorf("state = %q %q", st.PublicURL, st.AllowHosts)
	}
	b, _ := os.ReadFile(h.unitPath())
	if !strings.Contains(string(b), "--allow-host hooks.example.com") {
		t.Errorf("unit lacks the allow-host:\n%s", b)
	}

	// The same URL again changes nothing.
	if code := h.setup("--non-interactive", "--public-url", "https://HOOKS.example.com/webhook"); code != ExitOK {
		t.Fatalf("again: exit %d\n%s", code, h.stderr)
	}
	if !strings.Contains(h.stdout.String(), "(saved)") || strings.Contains(h.output(), "dedupe") {
		t.Errorf("same URL:\n%s", h.output())
	}

	// A new URL replaces the host and says the daemon restarts. State
	// survives the restart, so the warning no longer says it empties.
	h.stdout.Reset()
	h.stderr.Reset()
	if code := h.setup("--non-interactive", "--public-url", "https://other.example.com:8443/webhook"); code != ExitOK {
		t.Fatalf("new URL: exit %d\n%s", code, h.stderr)
	}
	if st := h.state(); !reflect.DeepEqual(st.AllowHosts, []string{"other.example.com:8443"}) {
		t.Errorf("allow hosts = %q", st.AllowHosts)
	}
	if out := h.output(); !strings.Contains(out, "restarts with the new allow-host.") || strings.Contains(out, "dedupe set") {
		t.Errorf("restart note:\n%s", out)
	}
	b, _ = os.ReadFile(h.unitPath())
	if strings.Contains(string(b), "hooks.example.com") || !strings.Contains(string(b), "other.example.com:8443") {
		t.Errorf("unit:\n%s", b)
	}
}

// A smee URL is redacted everywhere but the state file and gh's input, and
// needs no allow-host.
func TestSetupSmeeURL(t *testing.T) {
	h := newHarness(t, "linux")
	smee := "https://smee.io/PrivateChannel42"
	h.leakURL = smee
	code := h.setup("--non-interactive", "--public-url", smee, "--allow-trial-url", "--repo", "o/r")
	if code != ExitOK {
		t.Fatalf("exit %d\n%s\n%s", code, h.stdout, h.stderr)
	}
	st := h.state()
	if st.PublicURL != smee || len(st.AllowHosts) != 0 || len(st.Hooks) != 1 {
		t.Errorf("state = %+v", st)
	}
	if !strings.Contains(h.output(), smeeRedacted) {
		t.Errorf("redacted URL not shown:\n%s", h.output())
	}
	if r := h.report(); check(t, r, "D8").Status != StatusOK {
		t.Errorf("D8 = %+v", check(t, r, "D8"))
	}
}

// B11: the hook list and the classify table.
func TestHookList(t *testing.T) {
	other := "https://elsewhere.example.com/webhook"
	unrelated := func(n int) []fakeHook {
		out := make([]fakeHook, n)
		for i := range out {
			out[i] = fakeHook{ID: int64(i + 1), Active: true, Events: []string{"push"}, URL: other}
		}
		return out
	}
	for _, tc := range []struct {
		name  string
		hooks []fakeHook
		adopt int64 // 0: a new hook is created
		pages int
		fail  bool
		// refused: GitHub answers the create with 422 (fakeGH.reply).
		refused bool
	}{
		{name: "no hooks", pages: 1},
		{name: "same URL with workflow_run", hooks: []fakeHook{{ID: 9, Active: true, Events: []string{"workflow_run"}, URL: hookURL}}, adopt: 9, pages: 1},
		{name: "same URL with *", hooks: []fakeHook{{ID: 9, Active: true, Events: []string{"*"}, URL: hookURL}}, adopt: 9, pages: 1},
		{name: "same URL other spelling", hooks: []fakeHook{{ID: 9, Active: true, Events: []string{"push", "workflow_run"}, URL: "https://HOOKS.example.com:443/webhook"}}, adopt: 9, pages: 1},
		{name: "same URL other events only", hooks: []fakeHook{{ID: 9, Active: true, Events: []string{"push"}, URL: hookURL}}, pages: 1},
		{name: "same URL inactive", hooks: []fakeHook{{ID: 9, Active: false, Events: []string{"workflow_run"}, URL: hookURL}}, pages: 1, refused: true},
		{name: "same URL form content", hooks: []fakeHook{{ID: 9, Active: true, Events: []string{"workflow_run"}, URL: hookURL, ContentType: "form"}}, pages: 1},
		{name: "other URL with workflow_run", hooks: []fakeHook{{ID: 9, Active: true, Events: []string{"workflow_run"}, URL: other}}, pages: 1},
		{name: "two matches adopt the lower id", hooks: []fakeHook{
			{ID: 12, Active: true, Events: []string{"workflow_run"}, URL: hookURL},
			{ID: 7, Active: true, Events: []string{"workflow_run"}, URL: hookURL},
		}, adopt: 7, pages: 1},
		{name: "150 hooks, match on page 2", hooks: append(unrelated(149), fakeHook{ID: 500, Active: true, Events: []string{"workflow_run"}, URL: hookURL}), adopt: 500, pages: 2},
		{name: "full third page", hooks: unrelated(300), pages: 3, fail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := withURL(t)
			for _, fh := range tc.hooks {
				fh.Secret = generated
				h.sys.gh.add("repos/o/r", fh)
			}
			code := h.setup("--non-interactive", "--repo", "o/r")
			if (tc.fail || tc.refused) != (code != ExitOK) {
				t.Fatalf("exit %d\n%s", code, h.output())
			}
			gets := h.ghAPI("GET")
			if len(gets) != tc.pages {
				t.Errorf("%d list pages read, want %d", len(gets), tc.pages)
			}
			for i, c := range gets {
				if want := "repos/o/r/hooks?per_page=100&page=" + string(rune('1'+i)); c.cmd.Args[6] != want {
					t.Errorf("list call %d = %s", i, c.cmd.Args[6])
				}
			}
			var creates []call
			for _, c := range h.ghAPI("POST") {
				if strings.HasSuffix(c.cmd.Args[6], "/hooks") {
					creates = append(creates, c)
				}
			}
			st := h.state()
			switch {
			case tc.fail:
				if len(creates) != 0 || len(st.Hooks) != 0 {
					t.Errorf("created %d, recorded %+v", len(creates), st.Hooks)
				}
				if !strings.Contains(h.output(), "more than 300 hooks") {
					t.Errorf("output:\n%s", h.output())
				}
			case tc.refused:
				if len(creates) != 1 || len(st.Hooks) != 0 {
					t.Errorf("created %d, recorded %+v", len(creates), st.Hooks)
				}
			case tc.adopt != 0:
				want := []HookState{{Scope: "repo", Target: "o/r", ID: tc.adopt, Created: false}}
				if len(creates) != 0 || !reflect.DeepEqual(st.Hooks, want) {
					t.Errorf("created %d, recorded %+v", len(creates), st.Hooks)
				}
			default:
				if len(creates) != 1 || len(st.Hooks) != 1 || !st.Hooks[0].Created {
					t.Errorf("created %d, recorded %+v", len(creates), st.Hooks)
				}
			}
			if tc.name == "two matches adopt the lower id" && !strings.Contains(h.output(), "hooks 12 also post to this URL") {
				t.Errorf("other match not reported:\n%s", h.output())
			}
			if strings.HasPrefix(tc.name, "same URL inactive") || strings.HasPrefix(tc.name, "same URL form") {
				if !strings.Contains(h.output(), "hooks 9 post workflow_run to this URL but are inactive or do not send JSON") {
					t.Errorf("unusable hook not reported:\n%s", h.output())
				}
			}
		})
	}
}

// B12: the create body, the flags, and the record before S7.
func TestHookCreate(t *testing.T) {
	for _, tc := range []struct {
		flag, name, path, scope string
	}{
		{"--repo", "o/r", "repos/o/r", "repo"},
		{"--org", "acme", "orgs/acme", "org"},
	} {
		t.Run(tc.scope, func(t *testing.T) {
			h := withURL(t)
			recorded := false
			h.sys.onRun = func(c sysexec.Cmd) {
				if c.Path == ghBin && len(c.Args) > 6 && strings.HasSuffix(c.Args[6], "/pings") {
					st := h.state()
					recorded = len(st.Hooks) == 1 && st.Hooks[0].Created
				}
			}
			if code := h.setup("--non-interactive", tc.flag, tc.name); code != ExitOK {
				t.Fatalf("exit %d\n%s", code, h.output())
			}
			posts := h.ghAPI("POST")
			if len(posts) != 2 {
				t.Fatalf("POST calls: %v", posts)
			}
			want := []string{"api", "--hostname", "github.com", "--method", "POST", "--include", tc.path + "/hooks", "--input", "-"}
			if !reflect.DeepEqual(posts[0].cmd.Args, want) {
				t.Errorf("create argv = %q", posts[0].cmd.Args)
			}
			body := `{"name":"web","active":true,"events":["workflow_run"],"config":{"url":"` + hookURL + `","content_type":"json","secret":"` + generated + `","insecure_ssl":"0"}}`
			if string(posts[0].cmd.Stdin) != body {
				t.Errorf("body = %s", posts[0].cmd.Stdin)
			}
			id := h.sys.gh.hooks[tc.path][0].ID
			if posts[1].cmd.Args[6] != hookPath(target{scope: tc.scope, name: tc.name}, id)+"/pings" {
				t.Errorf("ping = %q", posts[1].cmd.Args)
			}
			if !recorded {
				t.Error("the hook was not recorded with created: true before the ping")
			}
			for _, c := range h.sys.calls() {
				if c.cmd.Path == ghBin && !strings.Contains(strings.Join(c.cmd.Args, " "), "--hostname github.com") {
					t.Errorf("gh call without --hostname: %s", c)
				}
			}
			if !strings.Contains(h.stdout.String(), "created and verified by a ping") {
				t.Errorf("output:\n%s", h.output())
			}
			if want := []HookState{{Scope: tc.scope, Target: tc.name, ID: id, Created: true}}; !reflect.DeepEqual(h.state().Hooks, want) {
				t.Errorf("hooks = %+v", h.state().Hooks)
			}
		})
	}
}

// B12: a ping that never arrives deletes a created hook and leaves an
// adopted one, and each diagnosis follows its counter.
func TestHookPingMissing(t *testing.T) {
	for _, tc := range []struct {
		name    string
		adopt   bool
		prepare func(h *harness)
		why     string
	}{
		{name: "no change", prepare: func(h *harness) { h.sys.gh.dropPings = true }, why: "no rejection counter changed in 30s"},
		{name: "host", prepare: func(h *harness) { h.sys.gh.pingHost = "evil.example.com" }, why: "host rejections rose"},
		{name: "signature, adopted", adopt: true, why: "signature rejections rose"},
		{name: "no change, adopted", adopt: true, prepare: func(h *harness) { h.sys.gh.dropPings = true }, why: "no rejection counter changed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := withURL(t)
			var adopted *fakeHook
			if tc.adopt {
				adopted = h.sys.gh.add("repos/o/r", fakeHook{ID: 77, Active: true, Events: []string{"workflow_run"}, URL: hookURL, Secret: testkit.Secret})
			}
			if tc.prepare != nil {
				tc.prepare(h)
			}
			start := h.now
			if code := h.setup("--non-interactive", "--repo", "o/r"); code != ExitFailed {
				t.Fatalf("exit %d\n%s", code, h.output())
			}
			if !strings.Contains(h.output(), tc.why) {
				t.Errorf("want %q in:\n%s", tc.why, h.output())
			}
			if waited := h.now.Sub(start); waited < PingWait {
				t.Errorf("waited %v", waited)
			}
			deletes := h.ghAPI("DELETE")
			if tc.adopt {
				if len(deletes) != 0 || len(h.sys.gh.hooks["repos/o/r"]) != 1 || h.sys.gh.hooks["repos/o/r"][0] != adopted {
					t.Errorf("adopted hook touched: deletes %v", deletes)
				}
				if !strings.Contains(h.output(), "left alone") {
					t.Errorf("output:\n%s", h.output())
				}
			} else if len(deletes) != 1 || len(h.sys.gh.hooks["repos/o/r"]) != 0 {
				t.Errorf("created hook not deleted: %v", deletes)
			}
			if len(h.state().Hooks) != 0 {
				t.Errorf("hooks recorded: %+v", h.state().Hooks)
			}
		})
	}
}

// A second run adopts the hook the first created and keeps created: true.
func TestHookRerunAdopts(t *testing.T) {
	h := withURL(t)
	if code := h.setup("--non-interactive", "--repo", "o/r"); code != ExitOK {
		t.Fatalf("first: exit %d\n%s", code, h.output())
	}
	first := h.state().Hooks
	h.sys.reset()
	if code := h.setup("--non-interactive", "--repo", "o/r"); code != ExitOK {
		t.Fatalf("second: exit %d\n%s", code, h.output())
	}
	if n := len(h.sys.gh.hooks["repos/o/r"]); n != 1 {
		t.Errorf("%d hooks on GitHub", n)
	}
	if len(h.ghAPI("POST")) != 1 {
		t.Errorf("POST calls: %v", h.ghAPI("POST"))
	}
	if !reflect.DeepEqual(h.state().Hooks, first) {
		t.Errorf("hooks = %+v, want %+v", h.state().Hooks, first)
	}
}

// S6 drops records of hooks GitHub no longer lists; a dry run only plans it.
func TestHookPruneGone(t *testing.T) {
	h := withURL(t)
	if code := h.setup("--non-interactive", "--repo", "o/r"); code != ExitOK {
		t.Fatalf("setup: exit %d\n%s", code, h.output())
	}
	old := h.state().Hooks[0].ID
	h.sys.gh.hooks["repos/o/r"] = nil
	h.sys.reset()
	h.stdout.Reset()
	if code := h.setup("--dry-run", "--repo", "o/r"); code != ExitOK {
		t.Fatalf("dry run: exit %d\n%s", code, h.output())
	}
	if !strings.Contains(h.output(), "would drop their records") {
		t.Errorf("dry run:\n%s", h.output())
	}
	if hs := h.state().Hooks; len(hs) != 1 || hs[0].ID != old {
		t.Errorf("dry run wrote state: %+v", hs)
	}
	h.stdout.Reset()
	if code := h.setup("--non-interactive", "--repo", "o/r"); code != ExitOK {
		t.Fatalf("setup: exit %d\n%s", code, h.output())
	}
	if !strings.Contains(h.output(), fmt.Sprintf("hooks %d are recorded but no longer on GitHub; dropped their records", old)) {
		t.Errorf("output:\n%s", h.output())
	}
	hs := h.state().Hooks
	if len(hs) != 1 || hs[0].ID == old || !hs[0].Created {
		t.Errorf("hooks = %+v", hs)
	}
}

// A hook setup created for an earlier public URL is reported with the
// command that deletes it, and left on GitHub and in the state file.
func TestHookPruneOtherURL(t *testing.T) {
	h := withURL(t)
	if code := h.setup("--non-interactive", "--repo", "o/r"); code != ExitOK {
		t.Fatalf("setup: exit %d\n%s", code, h.output())
	}
	old := h.state().Hooks[0].ID
	h.sys.reset()
	h.stdout.Reset()
	if code := h.setup("--non-interactive", "--public-url", "https://other.example.com/webhook", "--repo", "o/r"); code != ExitOK {
		t.Fatalf("setup: exit %d\n%s", code, h.output())
	}
	want := fmt.Sprintf("hook %d, which setup created, posts to another URL than https://other.example.com/webhook; left on GitHub. Delete it with gh api --hostname github.com --method DELETE repos/o/r/hooks/%d", old, old)
	if !strings.Contains(h.output(), want) {
		t.Errorf("want %q in:\n%s", want, h.output())
	}
	if len(h.ghAPI("DELETE")) != 0 {
		t.Errorf("deleted: %v", h.ghAPI("DELETE"))
	}
	if n := len(h.sys.gh.hooks["repos/o/r"]); n != 2 {
		t.Errorf("%d hooks on GitHub", n)
	}
	if hs := h.state().Hooks; len(hs) != 2 || hs[0].ID != old {
		t.Errorf("hooks = %+v", hs)
	}
}

// remoteD10 is doctor --remote's D10.
func remoteD10(t *testing.T, h *harness) Check {
	t.Helper()
	return check(t, runDoctor(context.Background(), h.env, doctorOpts{remote: true}), "D10")
}

// adoptHook puts an adoptable hook 5 on o/r and runs setup, which adopts it.
func adoptHook(t *testing.T) (*harness, *fakeHook) {
	t.Helper()
	h := withURL(t)
	fh := h.sys.gh.add("repos/o/r", fakeHook{ID: 5, Active: true, Events: []string{"workflow_run"}, URL: hookURL, Secret: generated})
	if code := h.setup("--non-interactive", "--repo", "o/r"); code != ExitOK {
		t.Fatalf("setup: exit %d\n%s", code, h.output())
	}
	if want := []HookState{{Scope: scopeRepo, Target: "o/r", ID: 5}}; !reflect.DeepEqual(h.state().Hooks, want) {
		t.Fatalf("hooks = %+v, want %+v", h.state().Hooks, want)
	}
	h.stdout.Reset()
	h.stderr.Reset()
	h.sys.reset()
	return h, fh
}

// An adopted hook repointed to another URL: a re-run drops its record,
// leaves the hook on GitHub, and creates one for the saved URL, after
// which D10 passes.
func TestHookRerunAdoptedRepointed(t *testing.T) {
	h, fh := adoptHook(t)
	fh.URL = "https://else.example.com/webhook"
	if c := remoteD10(t, h); c.Status != StatusFail {
		t.Fatalf("D10 before the re-run = %s %q", c.Status, c.Detail)
	}
	if code := h.setup("--non-interactive", "--repo", "o/r"); code != ExitOK {
		t.Fatalf("setup: exit %d\n%s", code, h.output())
	}
	if !strings.Contains(h.output(), "hook 5, which setup adopted, posts to another URL than https://hooks.example.com/webhook; dropped its record and left the hook on GitHub") {
		t.Errorf("output:\n%s", h.output())
	}
	if len(h.ghAPI("DELETE")) != 0 || len(h.ghAPI("PATCH")) != 0 {
		t.Errorf("hook 5 changed: %v", h.callNames())
	}
	hs := h.state().Hooks
	if len(hs) != 1 || hs[0].ID == 5 || !hs[0].Created {
		t.Errorf("hooks = %+v", hs)
	}
	if n := len(h.sys.gh.hooks["repos/o/r"]); n != 2 {
		t.Errorf("%d hooks on GitHub", n)
	}
	if c := remoteD10(t, h); c.Status != StatusOK {
		t.Errorf("D10 after the re-run = %s %q", c.Status, c.Detail)
	}
}

// An adopted hook that was deactivated: D10 names the reactivate command;
// a dry run only plans the drop; a re-run drops the record, gets GitHub's
// 422 on the create and names hook 5 with both commands, after which D10
// fails on the refusal. Reactivating hook 5 lets the next run adopt it
// again, which clears the refusal.
func TestHookRerunAdoptedInactive(t *testing.T) {
	h, fh := adoptHook(t)
	fh.Active = false
	patch := "gh api --hostname github.com --method PATCH repos/o/r/hooks/5 -F active=true"
	del := "gh api --hostname github.com --method DELETE repos/o/r/hooks/5"
	c := remoteD10(t, h)
	if c.Status != StatusFail {
		t.Fatalf("D10 before the re-run = %s %q", c.Status, c.Detail)
	}
	if !strings.Contains(c.Fix, patch) {
		t.Errorf("D10 fix = %q, want %q", c.Fix, patch)
	}

	if code := h.setup("--dry-run", "--repo", "o/r"); code != ExitOK {
		t.Fatalf("dry run: exit %d\n%s", code, h.output())
	}
	if !strings.Contains(h.output(), "hook 5, which setup adopted, is inactive; would drop its record") {
		t.Errorf("dry run:\n%s", h.output())
	}
	if want := []HookState{{Scope: scopeRepo, Target: "o/r", ID: 5}}; !reflect.DeepEqual(h.state().Hooks, want) {
		t.Errorf("dry run wrote state: %+v", h.state().Hooks)
	}
	h.stdout.Reset()
	h.stderr.Reset()
	h.sys.reset()

	if code := h.setup("--non-interactive", "--repo", "o/r"); code != ExitFailed {
		t.Fatalf("setup: exit %d\n%s", code, h.output())
	}
	for _, w := range []string{
		"hook 5, which setup adopted, is inactive; dropped its record and left the hook on GitHub",
		"Hook already exists on this repository",
		"hook 5 already posts workflow_run to https://hooks.example.com/webhook but is inactive",
		patch, del,
	} {
		if !strings.Contains(h.output(), w) {
			t.Errorf("want %q in:\n%s", w, h.output())
		}
	}
	if len(h.ghAPI("DELETE")) != 0 || len(h.ghAPI("PATCH")) != 0 {
		t.Errorf("hook 5 changed: %v", h.callNames())
	}
	if hs := h.state().Hooks; len(hs) != 0 {
		t.Errorf("hooks = %+v", hs)
	}
	if c := remoteD10(t, h); c.Status != StatusFail {
		t.Errorf("D10 after the re-run = %s %q", c.Status, c.Detail)
	}

	fh.Active = true
	h.stdout.Reset()
	h.stderr.Reset()
	if code := h.setup("--non-interactive", "--repo", "o/r"); code != ExitOK {
		t.Fatalf("setup after reactivating: exit %d\n%s", code, h.output())
	}
	if want := []HookState{{Scope: scopeRepo, Target: "o/r", ID: 5}}; !reflect.DeepEqual(h.state().Hooks, want) {
		t.Errorf("hooks = %+v, want %+v", h.state().Hooks, want)
	}
	if rs := h.state().HookRefusals; len(rs) != 0 {
		t.Errorf("refusals = %+v", rs)
	}
	if c := remoteD10(t, h); c.Status != StatusOK {
		t.Errorf("D10 after reactivating = %s %q", c.Status, c.Detail)
	}
}

// A 422 on the create leaves no hook recorded, the same as a setup that
// never reached the webhook step. setup records the refusal, so D10 fails
// on it instead of passing on the empty list.
func TestD10AfterRefusal(t *testing.T) {
	h := withURL(t)
	if c := remoteD10(t, h); c.Status != StatusOK || c.Detail != "no hooks recorded" {
		t.Errorf("D10 before any webhook step = %s %q", c.Status, c.Detail)
	}
	h.sys.gh.add("repos/o/r", fakeHook{ID: 9, Active: false, Events: []string{"workflow_run"}, URL: hookURL, Secret: generated})
	if code := h.setup("--non-interactive", "--repo", "o/r"); code != ExitFailed {
		t.Fatalf("exit %d\n%s", code, h.output())
	}
	if want := []HookRefusal{{Scope: scopeRepo, Target: "o/r"}}; !reflect.DeepEqual(h.state().HookRefusals, want) {
		t.Errorf("refusals = %+v, want %+v", h.state().HookRefusals, want)
	}
	c := remoteD10(t, h)
	if c.Status != StatusFail {
		t.Errorf("D10 = %s", c.Status)
	}
	if want := "no hooks recorded; GitHub refused the webhook on repos/o/r (HTTP 422) the last time setup tried to create one"; c.Detail != want {
		t.Errorf("detail = %q, want %q", c.Detail, want)
	}
	if want := "list the hooks with gh api --hostname github.com repos/o/r/hooks, reactivate or delete any inactive one that posts to https://hooks.example.com/webhook, then run gh-run-tap setup --repo o/r"; c.Fix != want {
		t.Errorf("fix = %q, want %q", c.Fix, want)
	}
}

// D10's Fix prints the saved URL only when it is valid: a hand-edited
// one with control characters, or an empty one, is not printed.
func TestD10RefusalInvalidURL(t *testing.T) {
	for _, u := range []string{"https://hooks.example.com/web\x1b[2Jhook\n", ""} {
		h := withURL(t)
		st := h.state()
		st.PublicURL = u
		st.HookRefusals = []HookRefusal{{Scope: scopeRepo, Target: "o/r"}}
		if err := writeState(h.statePath(), st); err != nil {
			t.Fatal(err)
		}
		c := remoteD10(t, h)
		if want := "list the hooks with gh api --hostname github.com repos/o/r/hooks, reactivate or delete any inactive one that posts to the saved public URL, then run gh-run-tap setup --repo o/r"; c.Fix != want {
			t.Errorf("URL %q: fix = %q, want %q", u, c.Fix, want)
		}
	}
}

// A refusal on one target fails D10 even when another target's hook is
// recorded and healthy.
func TestD10RefusalBesideRecordedHook(t *testing.T) {
	h, _ := adoptHook(t)
	h.sys.gh.status["POST repos/o/b/hooks"] = 422
	if code := h.setup("--non-interactive", "--repo", "o/b"); code != ExitFailed {
		t.Fatalf("exit %d\n%s", code, h.output())
	}
	c := remoteD10(t, h)
	if c.Status != StatusFail {
		t.Errorf("D10 = %s %q", c.Status, c.Detail)
	}
	if want := "repos/o/r hook 5 ok; GitHub refused the webhook on repos/o/b (HTTP 422) the last time setup tried to create one"; c.Detail != want {
		t.Errorf("detail = %q, want %q", c.Detail, want)
	}
	if !strings.Contains(c.Fix, "then run gh-run-tap setup --repo o/b") {
		t.Errorf("fix = %q", c.Fix)
	}

	// uninstall drops the refusal with the adopted hook's record.
	if code := h.uninstall("--non-interactive"); code != ExitOK {
		t.Fatalf("uninstall: exit %d\n%s", code, h.output())
	}
	if rs := h.state().HookRefusals; len(rs) != 0 {
		t.Errorf("refusals after uninstall = %+v", rs)
	}
}

// A hook setup created, then deactivated on GitHub: a re-run keeps its
// record, gets GitHub's 422 and records the refusal. Once the hook is
// reactivated, the next run verifies the hook it already records and
// clears the refusal, so D10 passes.
func TestHookRerunCreatedReactivated(t *testing.T) {
	h := withURL(t)
	if code := h.setup("--non-interactive", "--repo", "o/r"); code != ExitOK {
		t.Fatalf("setup: exit %d\n%s", code, h.output())
	}
	hs := h.state().Hooks
	if len(hs) != 1 || !hs[0].Created {
		t.Fatalf("hooks = %+v", hs)
	}
	created := hs
	fh := h.sys.gh.hooks["repos/o/r"][0]
	fh.Active = false
	h.stdout.Reset()
	h.stderr.Reset()
	h.sys.reset()

	if code := h.setup("--non-interactive", "--repo", "o/r"); code != ExitFailed {
		t.Fatalf("setup with the hook inactive: exit %d\n%s", code, h.output())
	}
	if want := []HookRefusal{{Scope: scopeRepo, Target: "o/r"}}; !reflect.DeepEqual(h.state().HookRefusals, want) {
		t.Errorf("refusals = %+v, want %+v", h.state().HookRefusals, want)
	}
	if c := remoteD10(t, h); c.Status != StatusFail {
		t.Errorf("D10 with the hook inactive = %s %q", c.Status, c.Detail)
	}

	fh.Active = true
	h.stdout.Reset()
	h.stderr.Reset()
	h.sys.reset()
	if code := h.setup("--non-interactive", "--repo", "o/r"); code != ExitOK {
		t.Fatalf("setup after reactivating: exit %d\n%s", code, h.output())
	}
	if !reflect.DeepEqual(h.state().Hooks, created) {
		t.Errorf("hooks = %+v, want %+v", h.state().Hooks, created)
	}
	if rs := h.state().HookRefusals; len(rs) != 0 {
		t.Errorf("refusals = %+v", rs)
	}
	if c := remoteD10(t, h); c.Status != StatusOK {
		t.Errorf("D10 after reactivating = %s %q", c.Status, c.Detail)
	}
}

// GitHub refuses a hook on a URL an inactive hook holds. setup prints
// GitHub's message, then the inactive hook's id with the commands that
// reactivate or delete it. It records the refusal and no hook.
func TestHookCreateRefusedByInactive(t *testing.T) {
	h := withURL(t)
	h.sys.gh.add("repos/o/r", fakeHook{ID: 9, Active: false, Events: []string{"workflow_run"}, URL: hookURL, Secret: generated})
	if code := h.setup("--non-interactive", "--repo", "o/r"); code != ExitFailed {
		t.Fatalf("exit %d\n%s", code, h.output())
	}
	for _, w := range []string{
		"GitHub refused the hook (HTTP 422): Validation Failed: Hook already exists on this repository",
		"hook 9 already posts workflow_run to https://hooks.example.com/webhook but is inactive: reactivate it with gh api --hostname github.com --method PATCH repos/o/r/hooks/9 -F active=true and run setup again to adopt it, or delete it with gh api --hostname github.com --method DELETE repos/o/r/hooks/9 and run setup again to create one",
	} {
		if !strings.Contains(h.output(), w) {
			t.Errorf("want %q in:\n%s", w, h.output())
		}
	}
	if len(h.ghAPI("DELETE")) != 0 || len(h.ghAPI("PATCH")) != 0 || len(h.sys.gh.hooks["repos/o/r"]) != 1 {
		t.Errorf("hook 9 changed: %v", h.callNames())
	}
	if hs := h.state().Hooks; len(hs) != 0 {
		t.Errorf("hooks = %+v", hs)
	}
}

// When the state file cannot record a new hook, setup deletes the hook
// rather than leave one it cannot find again.
func TestHookRecordFails(t *testing.T) {
	h := withURL(t)
	dir := filepath.Join(h.home, ".gh-run-tap")
	t.Cleanup(func() { os.Chmod(dir, 0o700) })
	h.sys.onRun = func(c sysexec.Cmd) {
		if c.Path != ghBin || len(c.Args) < 7 {
			return
		}
		switch {
		case c.Args[4] == "POST" && strings.HasSuffix(c.Args[6], "/hooks"):
			// privdir refuses a directory others can read.
			os.Chmod(dir, 0o750)
		case c.Args[4] == "DELETE":
			os.Chmod(dir, 0o700)
		}
	}
	if code := h.setup("--non-interactive", "--repo", "o/r"); code != ExitFailed {
		t.Fatalf("exit %d\n%s", code, h.output())
	}
	if len(h.ghAPI("DELETE")) != 1 || len(h.sys.gh.hooks["repos/o/r"]) != 0 {
		t.Errorf("hook not rolled back: %v", h.callNames())
	}
	if !strings.Contains(h.output(), "recording hook 1001: ") || !strings.Contains(h.output(), "deleted it") {
		t.Errorf("output:\n%s", h.output())
	}
	if hs := h.state().Hooks; len(hs) != 0 {
		t.Errorf("hooks = %+v", hs)
	}
}

// B12: 404 and 422 print their messages and are not retried; the
// preconditions stop before any API call.
func TestHookErrors(t *testing.T) {
	refresh := "gh auth refresh --hostname github.com --scopes write:repo_hook"
	for _, tc := range []struct {
		name    string
		prepare func(h *harness)
		want    []string
		api     int
	}{
		{name: "404 on list", prepare: func(h *harness) { h.sys.gh.status["GET repos/o/r/hooks"] = 404 }, want: []string{refresh, `"Webhooks" repository permission`}, api: 1},
		{name: "404 on create", prepare: func(h *harness) { h.sys.gh.status["POST repos/o/r/hooks"] = 404 }, want: []string{refresh}, api: 2},
		{name: "422 on create", prepare: func(h *harness) {
			h.sys.gh.status["POST repos/o/r/hooks"] = 422
			h.sys.gh.msg["POST repos/o/r/hooks"] = "Validation Failed: \x1b[31mHook already exists " + strings.Repeat("x", 300)
		}, want: []string{"HTTP 422", "Validation Failed: ", "Hook already exists"}, api: 2},
		{name: "422 with errors", prepare: func(h *harness) {
			h.sys.gh.status["POST repos/o/r/hooks"] = 422
			h.sys.gh.msg["POST repos/o/r/hooks"] = "Validation Failed"
			h.sys.gh.errs["POST repos/o/r/hooks"] = []any{
				map[string]string{"resource": "Hook", "code": "custom", "message": "Hook already exists on this repository"},
				"config.url is \u202einvalid " + strings.Repeat("x", 300),
			}
		}, want: []string{"(HTTP 422): Validation Failed: Hook already exists on this repository: config.url is invalid x"}, api: 2},
		{name: "not logged in", prepare: func(h *harness) { h.sys.gh.authFail = true }, want: []string{"gh auth login --hostname github.com"}},
		{name: "gh missing", prepare: func(h *harness) { h.noGH = true }, want: []string{"gh is not on PATH"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := withURL(t)
			tc.prepare(h)
			if code := h.setup("--non-interactive", "--repo", "o/r"); code != ExitFailed {
				t.Fatalf("exit %d\n%s", code, h.output())
			}
			for _, w := range tc.want {
				if !strings.Contains(h.output(), w) {
					t.Errorf("want %q in:\n%s", w, h.output())
				}
			}
			out := h.output()
			if strings.Contains(out, "\x1b") || strings.Contains(out, strings.Repeat("x", 200)) {
				t.Errorf("message not sanitized or cut:\n%q", out)
			}
			api := 0
			for _, c := range h.sys.calls() {
				if c.cmd.Path == ghBin && c.cmd.Args[0] == "api" {
					api++
				}
				if c.cmd.Path == ghBin && c.cmd.Args[0] == "auth" && c.cmd.Args[1] != "status" {
					t.Errorf("ran %s", c)
				}
			}
			if api != tc.api {
				t.Errorf("%d gh api calls, want %d", api, tc.api)
			}
			if len(h.state().Hooks) != 0 {
				t.Errorf("hooks recorded: %+v", h.state().Hooks)
			}
		})
	}
}

// An org's 404 names the org scope to add.
func TestHookOrgPermissionHelp(t *testing.T) {
	h := withURL(t)
	h.sys.gh.status["GET orgs/acme/hooks"] = 404
	if code := h.setup("--non-interactive", "--org", "acme"); code != ExitFailed {
		t.Fatalf("exit %d\n%s", code, h.output())
	}
	out := h.output()
	if !strings.Contains(out, "--scopes admin:org_hook") || strings.Contains(out, "write:repo_hook") {
		t.Errorf("output:\n%s", out)
	}
}

// --dry-run makes the list GET and prints the rest with the secret
// redacted.
func TestHookDryRun(t *testing.T) {
	for _, adopt := range []bool{false, true} {
		h := withURL(t)
		if adopt {
			h.sys.gh.add("repos/o/r", fakeHook{ID: 5, Active: true, Events: []string{"workflow_run"}, URL: hookURL, Secret: generated})
		}
		snap := h.snapshot()
		if code := h.setup("--dry-run", "--repo", "o/r"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.output())
		}
		for _, c := range h.sys.calls() {
			if !readOnly(c.cmd) {
				t.Errorf("not read-only: %s", c)
			}
		}
		if len(h.ghAPI("GET")) != 1 {
			t.Errorf("gh calls: %v", h.callNames())
		}
		if !reflect.DeepEqual(snap, h.snapshot()) {
			t.Error("home tree changed")
		}
		out := h.output()
		if adopt {
			if !strings.Contains(out, "would adopt hook 5") || !strings.Contains(out, "repos/o/r/hooks/5/pings") {
				t.Errorf("plan:\n%s", out)
			}
			continue
		}
		for _, w := range []string{
			`"api", "--hostname", "github.com", "--method", "POST", "--include", "repos/o/r/hooks", "--input", "-"] with stdin {"name":"web"`,
			`"secret":"<redacted>"`,
			`"--method", "POST", "--include", "repos/o/r/hooks/<id>/pings"]`,
			`"--method", "DELETE", "--include", "repos/o/r/hooks/<id>"]`,
		} {
			if !strings.Contains(out, w) {
				t.Errorf("plan lacks %q:\n%s", w, out)
			}
		}
	}
}

// Interactive targets are confirmed one by one, default No.
func TestHookInteractive(t *testing.T) {
	for _, answer := range []string{"y", ""} {
		h := withURL(t)
		h.interactive("", "o/r", answer, "")
		code := h.setup()
		if code != ExitOK {
			t.Fatalf("%q: exit %d\n%s", answer, code, h.output())
		}
		if got, want := len(h.state().Hooks), map[string]int{"y": 1, "": 0}[answer]; got != want {
			t.Errorf("%q: %d hooks recorded\n%s", answer, got, h.output())
		}
	}
}

// B13: uninstall deletes only created hooks and stops before the secret
// when a delete fails.
func TestUninstallHooks(t *testing.T) {
	prepare := func(t *testing.T) (*harness, int64) {
		h := withURL(t)
		h.sys.gh.add("repos/o/adopted", fakeHook{ID: 5, Active: true, Events: []string{"workflow_run"}, URL: hookURL, Secret: generated})
		if code := h.setup("--non-interactive", "--repo", "o/r", "--repo", "o/adopted"); code != ExitOK {
			t.Fatalf("setup: exit %d\n%s", code, h.output())
		}
		if n := len(h.state().Hooks); n != 2 {
			t.Fatalf("%d hooks recorded", n)
		}
		h.stdout.Reset()
		h.stderr.Reset()
		h.sys.reset()
		return h, h.sys.gh.hooks["repos/o/r"][0].ID
	}

	t.Run("deletes created only", func(t *testing.T) {
		h, id := prepare(t)
		if code := h.uninstall("--non-interactive", "--hooks", "--secret"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.output())
		}
		deletes := h.ghAPI("DELETE")
		if len(deletes) != 1 || deletes[0].cmd.Args[6] != hookPath(target{scope: scopeRepo, name: "o/r"}, id) {
			t.Errorf("deletes: %v", deletes)
		}
		if len(h.sys.gh.hooks["repos/o/r"]) != 0 || len(h.sys.gh.hooks["repos/o/adopted"]) != 1 {
			t.Error("wrong hooks deleted")
		}
		if !strings.Contains(h.stdout.String(), "left repos/o/adopted hook 5: setup adopted it") {
			t.Errorf("adopted hook not listed:\n%s", h.stdout)
		}
		if _, err := os.Stat(h.statePath()); err == nil {
			t.Error("state file kept")
		}
		if _, err := os.Stat(h.secretPath()); err == nil {
			t.Error("secret kept")
		}
	})

	t.Run("failed delete stops before the secret", func(t *testing.T) {
		h, id := prepare(t)
		h.sys.gh.status["DELETE repos/o/r/hooks"] = 500
		h.sys.gh.msg["DELETE repos/o/r/hooks"] = "Server Error"
		if code := h.uninstall("--non-interactive", "--hooks", "--secret"); code != ExitFailed {
			t.Fatalf("exit %d\n%s", code, h.output())
		}
		if len(h.ghAPI("DELETE")) != 1 {
			t.Errorf("deletes: %v", h.ghAPI("DELETE"))
		}
		if _, err := os.Stat(h.secretPath()); err != nil {
			t.Errorf("secret touched: %v", err)
		}
		if !h.sys.loaded {
			t.Error("service removed")
		}
		// A failed run leaves the adopted record for the run that finishes.
		want := []HookState{{Scope: scopeRepo, Target: "o/r", ID: id, Created: true}, {Scope: scopeRepo, Target: "o/adopted", ID: 5}}
		if !reflect.DeepEqual(h.state().Hooks, want) {
			t.Errorf("hooks = %+v", h.state().Hooks)
		}
		if !strings.Contains(h.stdout.String(), "HTTP 500: Server Error") {
			t.Errorf("output:\n%s", h.output())
		}
	})

	t.Run("already gone", func(t *testing.T) {
		h, _ := prepare(t)
		h.sys.gh.hooks["repos/o/r"] = nil
		if code := h.uninstall("--non-interactive", "--hooks"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.output())
		}
		if len(h.ghAPI("GET")) != 1 || !strings.Contains(h.stdout.String(), "is already gone") {
			t.Errorf("404 not confirmed by a list:\n%s", h.output())
		}
	})

	// GitHub sends 404 to a token without hook permission too: the list
	// confirms, and a failed list keeps the record and stops the run.
	t.Run("404 without permission", func(t *testing.T) {
		h, id := prepare(t)
		h.sys.gh.status["DELETE repos/o/r/hooks"] = 404
		h.sys.gh.status["GET repos/o/r/hooks"] = 404
		if code := h.uninstall("--non-interactive", "--hooks", "--secret"); code != ExitFailed {
			t.Fatalf("exit %d\n%s", code, h.output())
		}
		if len(h.sys.gh.hooks["repos/o/r"]) != 1 {
			t.Error("hook gone from the fake")
		}
		if _, err := os.Stat(h.secretPath()); err != nil {
			t.Errorf("secret touched: %v", err)
		}
		if !h.sys.loaded {
			t.Error("service removed")
		}
		want := []HookState{{Scope: scopeRepo, Target: "o/r", ID: id, Created: true}, {Scope: scopeRepo, Target: "o/adopted", ID: 5}}
		if !reflect.DeepEqual(h.state().Hooks, want) {
			t.Errorf("hooks = %+v", h.state().Hooks)
		}
		if !strings.Contains(h.stdout.String(), "the delete got HTTP 404 and the hook list failed") {
			t.Errorf("output:\n%s", h.output())
		}
	})

	t.Run("404 but still listed", func(t *testing.T) {
		h, id := prepare(t)
		h.sys.gh.status["DELETE repos/o/r/hooks"] = 404
		if code := h.uninstall("--non-interactive", "--hooks"); code != ExitFailed {
			t.Fatalf("exit %d\n%s", code, h.output())
		}
		if !strings.Contains(h.stdout.String(), "still listed") || !h.sys.loaded {
			t.Errorf("output:\n%s", h.output())
		}
		if hs := h.state().Hooks; len(hs) != 2 || hs[0].ID != id {
			t.Errorf("hooks = %+v", hs)
		}
	})

	// A failure after the hooks step keeps the adopted records, as a
	// locked Keychain would.
	t.Run("later failure keeps adopted records", func(t *testing.T) {
		h, _ := prepare(t)
		h.sys.failStop = true
		if code := h.uninstall("--non-interactive", "--hooks", "--secret"); code != ExitFailed {
			t.Fatalf("exit %d\n%s", code, h.output())
		}
		want := []HookState{{Scope: scopeRepo, Target: "o/adopted", ID: 5}}
		if !reflect.DeepEqual(h.state().Hooks, want) {
			t.Errorf("hooks = %+v", h.state().Hooks)
		}
	})

	// A dry run prints its plan and exits 0 without gh, saying where the
	// real run would stop.
	t.Run("dry run without gh", func(t *testing.T) {
		h, _ := prepare(t)
		h.noGH = true
		if code := h.uninstall("--dry-run", "--hooks", "--secret"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.output())
		}
		out := h.stdout.String()
		if !strings.Contains(out, "gh is not on PATH") || !strings.Contains(out, "The real run would stop here") {
			t.Errorf("plan:\n%s", out)
		}
		if strings.Contains(out, "service:") {
			t.Errorf("plan goes past where the real run stops:\n%s", out)
		}
	})

	t.Run("without --hooks", func(t *testing.T) {
		h, id := prepare(t)
		if code := h.uninstall("--non-interactive"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.output())
		}
		if len(h.ghAPI("DELETE")) != 0 || !strings.Contains(h.stdout.String(), "pass --hooks") {
			t.Errorf("output:\n%s", h.output())
		}
		want := []HookState{{Scope: scopeRepo, Target: "o/r", ID: id, Created: true}}
		if !reflect.DeepEqual(h.state().Hooks, want) {
			t.Errorf("hooks = %+v", h.state().Hooks)
		}
	})

	t.Run("dry run", func(t *testing.T) {
		h, id := prepare(t)
		snap := h.snapshot()
		if code := h.uninstall("--dry-run", "--hooks", "--secret"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.output())
		}
		for _, c := range h.sys.calls() {
			if c.cmd.Path == ghBin || !readOnly(c.cmd) {
				t.Errorf("dry run ran %s", c)
			}
		}
		if !reflect.DeepEqual(snap, h.snapshot()) {
			t.Error("home tree changed")
		}
		if want := `would: hooks: run ["` + ghBin + `", "api", "--hostname", "github.com", "--method", "DELETE", "--include", "` + hookPath(target{scope: scopeRepo, name: "o/r"}, id) + `"]`; !strings.Contains(h.stdout.String(), want) {
			t.Errorf("plan lacks %q:\n%s", want, h.stdout)
		}
		// The real run removes the state file, so the plan says so.
		if want := "would: state: remove " + h.statePath(); !strings.Contains(h.stdout.String(), want) {
			t.Errorf("plan lacks %q:\n%s", want, h.stdout)
		}
		if code := h.uninstall("--non-interactive", "--hooks", "--secret"); code != ExitOK {
			t.Fatalf("real run: exit %d\n%s", code, h.output())
		}
		if exists(h.statePath()) {
			t.Error("real run kept the state file")
		}
	})

	t.Run("dry run without --hooks keeps the state file", func(t *testing.T) {
		h, _ := prepare(t)
		if code := h.uninstall("--dry-run", "--secret"); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.output())
		}
		if want := "would: state: keep " + h.statePath(); !strings.Contains(h.stdout.String(), want) {
			t.Errorf("plan lacks %q:\n%s", want, h.stdout)
		}
	})

	t.Run("Ctrl-C at the confirm", func(t *testing.T) {
		h, id := prepare(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		h.env.StdinTTY = true
		h.env.Stdin = readFunc(func(p []byte) (int, error) {
			cancel()
			return copy(p, "y\n"), nil
		})
		if code := Uninstall(ctx, h.env, nil); code != ExitSIGINT {
			t.Fatalf("exit %d, want %d\n%s", code, ExitSIGINT, h.output())
		}
		if len(h.ghAPI("DELETE")) != 0 || !h.sys.loaded {
			t.Errorf("acted after the signal: %v", h.callNames())
		}
		// The adopted record stays too: a cancelled run leaves the state
		// file as it was.
		want := []HookState{{Scope: scopeRepo, Target: "o/r", ID: id, Created: true}, {Scope: scopeRepo, Target: "o/adopted", ID: 5}}
		if !reflect.DeepEqual(h.state().Hooks, want) {
			t.Errorf("hooks = %+v", h.state().Hooks)
		}
	})
}

// D8 and D10.
func TestDoctorHooks(t *testing.T) {
	remote := func(h *harness) Report {
		return runDoctor(context.Background(), h.env, doctorOpts{remote: true})
	}
	t.Run("D8 ok", func(t *testing.T) {
		h := withURL(t)
		wantStatus(t, h.report(), "D8", StatusOK, "hooks.example.com")
	})
	t.Run("D8 fail", func(t *testing.T) {
		h := withURL(t)
		st := h.state()
		st.PublicURL = "https://moved.example.com/webhook"
		if err := writeState(h.statePath(), st); err != nil {
			t.Fatal(err)
		}
		wantStatus(t, h.report(), "D8", StatusFail, "moved.example.com")
	})
	t.Run("D10 no hooks", func(t *testing.T) {
		h := withURL(t)
		r := remote(h)
		wantStatus(t, r, "D10", StatusOK, "")
		if len(r.Checks) != 12 {
			t.Errorf("%d checks", len(r.Checks))
		}
	})
	for _, tc := range []struct {
		name   string
		break_ func(h *harness, fh *fakeHook)
		status string
		fix    string
	}{
		{name: "ok", break_: func(*harness, *fakeHook) {}, status: StatusOK},
		{name: "deleted", break_: func(h *harness, _ *fakeHook) { h.sys.gh.hooks["repos/o/r"] = nil }, status: StatusFail,
			fix: "run gh-run-tap setup --repo o/r, which drops its record"},
		{name: "not JSON", break_: func(_ *harness, fh *fakeHook) { fh.ContentType = "form" }, status: StatusFail,
			fix: "--method DELETE repos/o/r/hooks/"},
		{name: "inactive", break_: func(_ *harness, fh *fakeHook) { fh.Active = false }, status: StatusFail},
		{name: "no workflow_run", break_: func(_ *harness, fh *fakeHook) { fh.Events = []string{"push"} }, status: StatusFail},
		{name: "other URL", break_: func(_ *harness, fh *fakeHook) { fh.URL = "https://else.example.com/webhook" }, status: StatusFail,
			fix: "delete hook 1001 with gh api --hostname github.com --method DELETE repos/o/r/hooks/1001, then run gh-run-tap setup --repo o/r"},
		{name: "server error", break_: func(h *harness, _ *fakeHook) { h.sys.gh.status["GET repos/o/r/hooks/"] = 502 }, status: StatusWarn},
		{name: "gh missing", break_: func(h *harness, _ *fakeHook) { h.noGH = true }, status: StatusWarn},
	} {
		t.Run("D10 "+tc.name, func(t *testing.T) {
			h := withURL(t)
			if code := h.setup("--non-interactive", "--repo", "o/r"); code != ExitOK {
				t.Fatalf("setup: exit %d\n%s", code, h.output())
			}
			h.sys.reset()
			tc.break_(h, h.sys.gh.hooks["repos/o/r"][0])
			r := remote(h)
			c := check(t, r, "D10")
			if c.Status != tc.status {
				t.Errorf("D10 = %s %q, want %s", c.Status, c.Detail, tc.status)
			}
			if !strings.Contains(c.Fix, tc.fix) {
				t.Errorf("D10 fix = %q, want %q", c.Fix, tc.fix)
			}
			for _, c := range h.sys.calls() {
				if mutating(c.cmd) {
					t.Errorf("doctor ran %s", c)
				}
			}
		})
	}
}

// A trial URL needs a second confirmation in an interactive run.
func TestHookTrialConfirm(t *testing.T) {
	for _, tc := range []struct{ url, answer string }{
		{"https://abc-def.trycloudflare.com/webhook", "n"},
		{"https://abc-def.trycloudflare.com/webhook", "y"},
		{"https://abc.trycloudflare.com:8443/webhook", "n"},
		{"https://abc.trycloudflare.com:8443/webhook", "y"},
	} {
		answer := tc.answer
		h := newHarness(t, "linux")
		if code := h.setup("--non-interactive", "--public-url", tc.url); code != ExitOK {
			t.Fatalf("setup: exit %d\n%s", code, h.output())
		}
		h.sys.reset()
		h.interactive("", answer)
		if code := h.setup("--repo", "o/r"); code != ExitOK {
			t.Fatalf("%q: exit %d\n%s", answer, code, h.output())
		}
		if !strings.Contains(h.stderr.String(), "is a trial URL") {
			t.Errorf("%q: not asked:\n%s", answer, h.output())
		}
		if got := len(h.state().Hooks); (answer == "y") != (got == 1) {
			t.Errorf("%q: %d hooks recorded\n%s", answer, got, h.output())
		}
		if answer == "n" && len(h.ghAPI("GET")) != 0 {
			t.Errorf("listed hooks after No: %v", h.callNames())
		}
	}
}

// A signal during S7 deletes the hook this run created, drops it from the
// state file and exits 130 or 143. An adopted hook is left on GitHub.
func TestHookSignal(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
		want  int
		// method and at are the gh api call the signal arrives during;
		// method defaults to POST.
		method, at string
		adopt      bool
		// full puts 150 unrelated hooks on the target, so the list has a
		// second page.
		full bool
	}{
		{name: "SIGINT during the ping wait", at: "/pings", want: ExitSIGINT},
		{name: "SIGTERM during the ping wait", cause: ErrSIGTERM, at: "/pings", want: ExitSIGTERM},
		{name: "SIGINT during the create", at: "/hooks", want: ExitSIGINT},
		{name: "SIGINT during the list", method: "GET", at: "/hooks?per_page=100&page=1", want: ExitSIGINT},
		{name: "SIGINT between list pages", method: "GET", at: "/hooks?per_page=100&page=1", want: ExitSIGINT, full: true},
		{name: "SIGINT, adopted", at: "/pings", want: ExitSIGINT, adopt: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := withURL(t)
			if tc.adopt {
				h.sys.gh.add("repos/o/r", fakeHook{ID: 77, Active: true, Events: []string{"workflow_run"}, URL: hookURL, Secret: generated})
			}
			for i := 0; tc.full && i < 150; i++ {
				h.sys.gh.add("repos/o/r", fakeHook{Active: true, Events: []string{"push"}, URL: "https://elsewhere.example.com/webhook"})
			}
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			method := tc.method
			if method == "" {
				method = "POST"
			}
			h.sys.onRun = func(c sysexec.Cmd) {
				if c.Path == ghBin && len(c.Args) > 6 && c.Args[4] == method && strings.HasSuffix(c.Args[6], tc.at) {
					cancel(tc.cause)
				}
			}
			if code := Setup(ctx, h.env, []string{"--non-interactive", "--repo", "o/r"}); code != tc.want {
				t.Fatalf("exit %d, want %d\n%s", code, tc.want, h.output())
			}
			if method == "GET" {
				if n := len(h.ghAPI("GET")); n != 1 || len(h.ghAPI("POST")) != 0 || len(h.ghAPI("DELETE")) != 0 {
					t.Errorf("gh api after the signal: %v", h.callNames())
				}
				if len(h.state().Hooks) != 0 {
					t.Errorf("hooks recorded: %+v", h.state().Hooks)
				}
				return
			}
			if len(h.state().Hooks) != 0 {
				t.Errorf("hooks recorded: %+v", h.state().Hooks)
			}
			deletes := h.ghAPI("DELETE")
			if tc.adopt {
				if len(deletes) != 0 || len(h.sys.gh.hooks["repos/o/r"]) != 1 {
					t.Errorf("adopted hook touched: deletes %v", deletes)
				}
				return
			}
			if len(deletes) != 1 || len(h.sys.gh.hooks["repos/o/r"]) != 0 {
				t.Errorf("created hook not deleted: deletes %v", deletes)
			}
			if !strings.Contains(h.stdout.String(), "deleted it") {
				t.Errorf("output:\n%s", h.output())
			}
		})
	}
}

// Ctrl-C at an S3 or S6 prompt ends the run as No: an Enter or y typed
// after the signal creates nothing.
func TestHookPromptSignal(t *testing.T) {
	for _, tc := range []struct {
		name  string
		url   string
		lines []string
		// at is the index of the line whose read the signal arrives
		// during.
		at int
	}{
		{name: "public URL", lines: []string{"https://other.example.com/webhook"}, at: 0},
		{name: "target", lines: []string{"", "o/r"}, at: 1},
		{name: "target confirm", lines: []string{"", "o/r", "y"}, at: 2},
		{name: "trial confirm", url: "https://abc-def.trycloudflare.com/webhook", lines: []string{"", "y"}, at: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, "linux")
			url := hookURL
			if tc.url != "" {
				url = tc.url
			}
			if code := h.setup("--non-interactive", "--public-url", url); code != ExitOK {
				t.Fatalf("setup: exit %d\n%s", code, h.output())
			}
			h.sys.reset()
			before := h.state()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			n := 0
			h.env.StdinTTY = true
			h.env.Stdin = readFunc(func(p []byte) (int, error) {
				if n >= len(tc.lines) {
					return 0, io.EOF
				}
				if n == tc.at {
					cancel()
				}
				l := tc.lines[n]
				n++
				return copy(p, l+"\n"), nil
			})
			var args []string
			if tc.url != "" {
				args = []string{"--repo", "o/r"}
			}
			if code := Setup(ctx, h.env, args); code != ExitSIGINT {
				t.Fatalf("exit %d, want %d\n%s", code, ExitSIGINT, h.output())
			}
			if len(h.ghAPI("POST")) != 0 || len(h.ghAPI("GET")) != 0 {
				t.Errorf("gh api after the signal: %v", h.callNames())
			}
			if after := h.state(); after.PublicURL != before.PublicURL || len(after.Hooks) != 0 {
				t.Errorf("state changed: %+v", after)
			}
		})
	}
}

// A message from GitHub keeps its errors[] text and stays within
// MaxGitHubText runes as a whole.
func TestGHMessage(t *testing.T) {
	body := `{"message":"Validation Failed","errors":[{"resource":"Hook","code":"custom","message":"Hook already exists"},"` + strings.Repeat("y", 300) + `",{"code":"missing"}]}`
	got := ghReply{status: 422, body: []byte(body)}.message("")
	if !strings.HasPrefix(got, "Validation Failed: Hook already exists: yyy") {
		t.Errorf("message = %q", got)
	}
	if n := utf8.RuneCountInString(got); n != MaxGitHubText {
		t.Errorf("message is %d runes, want %d", n, MaxGitHubText)
	}
	if got := (ghReply{status: 404, body: []byte(`{"message":"Not Found"}`)}).message(""); got != "Not Found" {
		t.Errorf("message = %q", got)
	}
}

// One PingWait deadline bounds the ping wait: probes that hang until their
// timeout do not stretch it to PingWait/PingPoll probe timeouts.
func TestHookPingDeadline(t *testing.T) {
	h := withURL(t)
	h.sys.gh.dropPings = true
	// The wait runs from the ping request to the rollback DELETE; doctor
	// probes after that.
	var pingAt, deleteAt time.Time
	h.sys.onRun = func(c sysexec.Cmd) {
		switch {
		case c.Path != ghBin || len(c.Args) < 7:
		case strings.HasSuffix(c.Args[6], "/pings"):
			pingAt = h.now
		case c.Args[4] == "DELETE":
			deleteAt = h.now
		}
	}
	probes := 0
	h.env.Probe = func(ctx context.Context, sock string) (*hub.Status, error) {
		if pingAt.IsZero() {
			return h.probe(ctx, sock)
		}
		// Hang until the probe's own timeout, on the fake clock.
		probes++
		d, ok := ctx.Deadline()
		if !ok {
			t.Fatal("probe without a deadline")
		}
		h.now = h.now.Add(time.Until(d))
		return nil, context.DeadlineExceeded
	}
	if code := h.setup("--non-interactive", "--repo", "o/r"); code != ExitFailed {
		t.Fatalf("exit %d\n%s", code, h.output())
	}
	if waited := deleteAt.Sub(pingAt); waited > PingWait || waited < PingWait-ProbeTimeout {
		t.Errorf("waited %v for the ping, want at most %v", waited, PingWait)
	}
	if probes == 0 {
		t.Error("no probe after the ping")
	}
	if len(h.sys.gh.hooks["repos/o/r"]) != 0 {
		t.Error("created hook not deleted")
	}
}
