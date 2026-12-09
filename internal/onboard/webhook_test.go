package onboard

import (
	"context"
	"io"
	"os"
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
		"https://Hooks.Example.com/webhook":         "https://hooks.example.com/webhook",
		"https://hooks.example.com:443/webhook":     "https://hooks.example.com/webhook",
		"https://hooks.example.com:8443/webhook":    "https://hooks.example.com:8443/webhook",
		"https://box.tail1234.ts.net:10000/webhook": "https://box.tail1234.ts.net:10000/webhook",
		"https://smee.io/AbC_d-1":                   "https://smee.io/AbC_d-1",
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
		"https://hooks.example.com/" + strings.Repeat("a", MaxPublicURL),
	} {
		if got, err := parsePublicURL(in); err == nil {
			t.Errorf("%q accepted as %q", in, got)
		}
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

	// A new URL replaces the host and warns about the restart.
	h.stdout.Reset()
	h.stderr.Reset()
	if code := h.setup("--non-interactive", "--public-url", "https://other.example.com:8443/webhook"); code != ExitOK {
		t.Fatalf("new URL: exit %d\n%s", code, h.stderr)
	}
	if st := h.state(); !reflect.DeepEqual(st.AllowHosts, []string{"other.example.com:8443"}) {
		t.Errorf("allow hosts = %q", st.AllowHosts)
	}
	if !strings.Contains(h.output(), "dedupe set and state cache") {
		t.Errorf("no restart warning:\n%s", h.output())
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
	}{
		{name: "no hooks", pages: 1},
		{name: "same URL with workflow_run", hooks: []fakeHook{{ID: 9, Active: true, Events: []string{"workflow_run"}, URL: hookURL}}, adopt: 9, pages: 1},
		{name: "same URL with *", hooks: []fakeHook{{ID: 9, Active: true, Events: []string{"*"}, URL: hookURL}}, adopt: 9, pages: 1},
		{name: "same URL other spelling", hooks: []fakeHook{{ID: 9, Active: true, Events: []string{"push", "workflow_run"}, URL: "https://HOOKS.example.com:443/webhook"}}, adopt: 9, pages: 1},
		{name: "same URL other events only", hooks: []fakeHook{{ID: 9, Active: true, Events: []string{"push"}, URL: hookURL}}, pages: 1},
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
			if tc.fail != (code != ExitOK) {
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
		want := []HookState{{Scope: scopeRepo, Target: "o/r", ID: id, Created: true}}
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
		if len(r.Checks) != 9 {
			t.Errorf("%d checks", len(r.Checks))
		}
	})
	for _, tc := range []struct {
		name   string
		break_ func(h *harness, fh *fakeHook)
		status string
	}{
		{name: "ok", break_: func(*harness, *fakeHook) {}, status: StatusOK},
		{name: "deleted", break_: func(h *harness, _ *fakeHook) { h.sys.gh.hooks["repos/o/r"] = nil }, status: StatusFail},
		{name: "inactive", break_: func(_ *harness, fh *fakeHook) { fh.Active = false }, status: StatusFail},
		{name: "no workflow_run", break_: func(_ *harness, fh *fakeHook) { fh.Events = []string{"push"} }, status: StatusFail},
		{name: "other URL", break_: func(_ *harness, fh *fakeHook) { fh.URL = "https://else.example.com/webhook" }, status: StatusFail},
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
			if c := check(t, r, "D10"); c.Status != tc.status {
				t.Errorf("D10 = %s %q, want %s", c.Status, c.Detail, tc.status)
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
	for _, answer := range []string{"n", "y"} {
		h := newHarness(t, "linux")
		if code := h.setup("--non-interactive", "--public-url", "https://abc-def.trycloudflare.com/webhook"); code != ExitOK {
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
	}{
		{name: "SIGINT during the ping wait", at: "/pings", want: ExitSIGINT},
		{name: "SIGTERM during the ping wait", cause: ErrSIGTERM, at: "/pings", want: ExitSIGTERM},
		{name: "SIGINT during the create", at: "/hooks", want: ExitSIGINT},
		{name: "SIGINT during the list", method: "GET", at: "/hooks?per_page=100&page=1", want: ExitSIGINT},
		{name: "SIGINT, adopted", at: "/pings", want: ExitSIGINT, adopt: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := withURL(t)
			if tc.adopt {
				h.sys.gh.add("repos/o/r", fakeHook{ID: 77, Active: true, Events: []string{"workflow_run"}, URL: hookURL, Secret: generated})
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
