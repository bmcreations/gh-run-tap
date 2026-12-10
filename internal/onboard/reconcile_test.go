package onboard

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/reconcile"
)

func unitWords(t *testing.T, h *harness) []string {
	t.Helper()
	b, err := os.ReadFile(h.unitPath())
	if err != nil {
		t.Fatal(err)
	}
	kind := kindSystemd
	if h.env.GOOS == "darwin" {
		kind = kindLaunchd
	}
	args, err := unitArgs(kind, b)
	if err != nil {
		t.Fatal(err)
	}
	return args
}

func ghArg(args []string) (string, bool) {
	i := slices.Index(args, "--gh")
	if i < 0 || i+1 >= len(args) {
		return "", false
	}
	return args[i+1], true
}

// B40: setup renders --gh with the gh LookPath returns, --no-reconcile
// leaves it out, and in both cases doctor's D5 sees no drift.
func TestSetupGHFlag(t *testing.T) {
	for _, goos := range bothOS {
		t.Run(goos, func(t *testing.T) {
			h := newHarness(t, goos)
			if code := h.setup("--non-interactive"); code != ExitOK {
				t.Fatalf("setup: exit %d\n%s", code, h.stderr)
			}
			if gh, ok := ghArg(unitWords(t, h)); !ok || gh != ghBin {
				t.Errorf("unit --gh = %q, %v; want %s", gh, ok, ghBin)
			}
			wantStatus(t, h.report(), "D5", StatusOK, "loaded")
			if d5 := check(t, h.report(), "D5"); strings.Contains(d5.Detail, "differs") {
				t.Errorf("D5 drift after setup: %s", d5.Detail)
			}

			if code := h.setup("--non-interactive", "--no-reconcile"); code != ExitOK {
				t.Fatalf("setup --no-reconcile: exit %d\n%s", code, h.stderr)
			}
			if gh, ok := ghArg(unitWords(t, h)); ok {
				t.Errorf("--no-reconcile unit still has --gh %s", gh)
			}
			if s := h.state().Service; s == nil || !s.NoReconcile {
				t.Errorf("state does not record --no-reconcile: %+v", s)
			}
			if d5 := check(t, h.report(), "D5"); d5.Status != StatusOK {
				t.Errorf("D5 after --no-reconcile: %s %s", d5.Status, d5.Detail)
			}

			// A plain run turns it back on.
			if code := h.setup("--non-interactive"); code != ExitOK {
				t.Fatalf("setup: exit %d\n%s", code, h.stderr)
			}
			if _, ok := ghArg(unitWords(t, h)); !ok {
				t.Error("a plain setup after --no-reconcile left --gh out")
			}
		})
	}
}

// With gh not on PATH the unit has no --gh; the webhook step reports the
// missing gh.
func TestSetupNoGHOnPath(t *testing.T) {
	h := newHarness(t, "linux")
	h.noGH = true
	if code := h.setup("--non-interactive"); code != ExitOK {
		t.Fatalf("setup: exit %d\n%s", code, h.stderr)
	}
	if gh, ok := ghArg(unitWords(t, h)); ok {
		t.Errorf("unit has --gh %s with gh off PATH", gh)
	}
	if d5 := check(t, h.report(), "D5"); d5.Status != StatusOK {
		t.Errorf("D5: %s %s", d5.Status, d5.Detail)
	}
}

// The dry-run plan names polling when the unit would carry --gh.
func TestSetupPlanPollLine(t *testing.T) {
	const line = "  poll GitHub through gh while agents are subscribed"
	for _, noReconcile := range []bool{false, true} {
		h := newHarness(t, "darwin")
		args := []string{"--dry-run", "--non-interactive"}
		if noReconcile {
			args = append(args, "--no-reconcile")
		}
		if code := h.setup(args...); code != ExitOK {
			t.Fatalf("dry run: exit %d\n%s", code, h.stderr)
		}
		out := h.stdout.String()
		if got := strings.Contains(out, line); got == noReconcile {
			t.Errorf("--no-reconcile=%v: plan has the poll line = %v\n%s", noReconcile, got, out)
		}
		if !noReconcile && !strings.Contains(out, "--gh") {
			t.Errorf("plan unit lacks --gh:\n%s", out)
		}
	}
}

func TestUnitSpecGH(t *testing.T) {
	u := goldenSpec()
	u.GH = "/opt/homebrew/bin/gh"
	if got := strings.Join(u.Args(), " "); !strings.Contains(got, "--log-file /Users/tester/.gh-run-tap/serve.log --gh /opt/homebrew/bin/gh") {
		t.Errorf("Args = %s", got)
	}
	for _, bad := range []string{"gh", "/opt/bin/gh\nExecStartPre=/bin/sh", "/a\x00b"} {
		u.GH = bad
		if err := u.Validate(); err == nil {
			t.Errorf("Validate accepted gh path %q", bad)
		}
	}
	// A path that needs quoting reads back as one word.
	u.GH = `/Users/te ster/bin/g"h%$`
	for _, kind := range []string{kindLaunchd, kindSystemd} {
		render := RenderSystemd
		if kind == kindLaunchd {
			render = RenderPlist
		}
		b, err := render(u)
		if err != nil {
			t.Fatal(err)
		}
		args, err := unitArgs(kind, b)
		if err != nil {
			t.Fatal(err)
		}
		if gh, _ := ghArg(args); gh != u.GH {
			t.Errorf("%s: --gh reads back as %q", kind, gh)
		}
	}
}

// B40: D11 golden output for each state, a slice 3 daemon with no
// reconcile object, and a daemon that does not answer. D11 never fails.
func TestDoctorD11(t *testing.T) {
	h0 := newHarness(t, "linux")
	now := h0.env.Now()
	at := func(d time.Duration) *time.Time { t := now.Add(d); return &t }
	msg := func(s string) *string { return &s }
	status := func(r hub.ReconcileStatus) *hub.Status {
		return &hub.Status{StartedAt: now.Add(-time.Hour), Rejections: map[string]uint64{}, Reconcile: &r}
	}
	stamp := now.Add(-20 * time.Minute).UTC().Format(time.RFC3339)
	started := now.Add(-time.Hour).UTC().Format(time.RFC3339)
	resume := now.Add(10 * time.Minute).UTC().Format(time.RFC3339)
	recovered := status(hub.ReconcileStatus{State: reconcile.StateOK, LastOKAt: at(-40 * time.Second), Calls: 12, Recovered: 3, RecoveredSinceDelivery: 2})
	recovered.LastDeliveryAt = at(-20 * time.Minute)
	cases := []struct {
		name   string
		status *hub.Status
		want   string
	}{
		{"ok", status(hub.ReconcileStatus{State: reconcile.StateOK, LastOKAt: at(-40 * time.Second), Calls: 12, NotModified: 9, Recovered: 1, RecoveredSinceDelivery: 1}),
			"ok   D11 reconcile: polling while agents are subscribed; last answer 40s ago; 12 calls, 9 not modified, 1 recovered since start\n"},
		{"idle", status(hub.ReconcileStatus{State: reconcile.StateIdle}),
			"ok   D11 reconcile: idle: no agent is subscribed, so nothing is polled\n"},
		{"off", status(hub.ReconcileStatus{State: reconcile.StateOff}),
			"warn D11 reconcile: off: the daemon runs without --gh, so a transition whose webhook never arrives is not found\n" +
				"     fix: run gh-run-tap setup\n"},
		{"no_gh", status(hub.ReconcileStatus{State: reconcile.StateNoGH, LastError: msg("stat /usr/local/bin/gh: no such file or directory")}),
			"warn D11 reconcile: the gh path the daemon was started with is missing or not executable; last error: stat /usr/local/bin/gh: no such file or directory\n" +
				"     fix: install the GitHub CLI, then run gh-run-tap setup\n"},
		{"auth", status(hub.ReconcileStatus{State: reconcile.StateAuth, LastError: msg("HTTP 401: Bad credentials")}),
			"warn D11 reconcile: gh is not signed in to github.com; the daemon checks again every 15m0s; last error: HTTP 401: Bad credentials\n" +
				"     fix: gh auth status\n"},
		{"rate_limited", status(hub.ReconcileStatus{State: reconcile.StateRateLimited, PausedUntil: at(10 * time.Minute)}),
			"warn D11 reconcile: GitHub's rate limit for gh is used up; polling resumes at " + resume + "\n"},
		{"backoff", status(hub.ReconcileStatus{State: reconcile.StateBackoff, PausedUntil: at(10 * time.Minute), LastError: msg("HTTP 502")}),
			"warn D11 reconcile: gh calls are failing; polling resumes at " + resume + "; last error: HTTP 502\n" +
				"     fix: read the log at $LOG\n"},
		{"timeout", status(hub.ReconcileStatus{State: reconcile.StateTimeout}),
			"warn D11 reconcile: gh calls are not answering within 10s; a gh blocked on a locked keyring looks like this\n" +
				"     fix: run gh auth status in a terminal; if it waits for the keyring, unlock it\n"},
		{"recovered since delivery", recovered,
			"warn D11 reconcile: polling while agents are subscribed; last answer 40s ago; 12 calls, 0 not modified, 3 recovered since start; webhooks are not arriving: 2 transitions were found by polling since the last delivery at " + stamp + "\n" +
				"     fix: run gh-run-tap doctor --remote to check the webhooks\n"},
		{"recovered, no delivery yet", status(hub.ReconcileStatus{State: reconcile.StateIdle, Recovered: 2, RecoveredSinceDelivery: 2}),
			"warn D11 reconcile: idle: no agent is subscribed, so nothing is polled; webhooks are not arriving: 2 transitions were found by polling and no delivery has arrived since the daemon started at " + started + "\n" +
				"     fix: run gh-run-tap doctor --remote to check the webhooks\n"},
		{"slice 3 daemon", &hub.Status{Rejections: map[string]uint64{}},
			"warn D11 reconcile: the daemon reports no reconciler; it started before this version\n" +
				"     fix: restart the daemon\n"},
		{"no answer", nil,
			"warn D11 reconcile: the daemon did not answer, so the reconcile state is unknown\n"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := configured(t, "linux")
			h.env.Probe = func(context.Context, string) (*hub.Status, error) {
				if c.status == nil {
					return nil, errors.New("connection refused")
				}
				return c.status, nil
			}
			r := h.report()
			if check(t, r, "D11").Status == StatusFail {
				t.Error("D11 failed")
			}
			var b strings.Builder
			Report{Checks: []Check{check(t, r, "D11")}}.writeText(&b)
			want := strings.ReplaceAll(c.want, "$LOG", h.env.logPath())
			if got := b.String(); got != want {
				t.Errorf("got\n%s\nwant\n%s", got, want)
			}
		})
	}
}
