package onboard

import (
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
)

const tsURL = "https://" + tsHost + "/webhook"

var (
	tsEnable = "funnel --bg --yes --https=443 --set-path=/webhook http://127.0.0.1:18470/webhook"
	tsOff    = "serve --https=443 --set-path=/webhook off"
)

// tsCalls lists the tailscale argv the run made, joined.
func (h *harness) tsCalls() []string {
	var out []string
	for _, c := range h.sys.calls() {
		if c.cmd.Path == tsBin {
			out = append(out, strings.Join(c.cmd.Args, " "))
		}
	}
	return out
}

// tsMutating lists the tailscale calls that change the serve config.
func (h *harness) tsMutating() []string {
	var out []string
	for _, c := range h.sys.calls() {
		if c.cmd.Path == tsBin && mutating(c.cmd) {
			out = append(out, strings.Join(c.cmd.Args, " "))
		}
	}
	return out
}

func funnelSetup(h *harness, args ...string) int {
	h.t.Helper()
	return h.setup(append([]string{"--non-interactive", "--start-tunnel", "tailscale"}, args...)...)
}

// S5 starts a Funnel with the exact argv, records it as setup's, and S3
// records the URL from status --json without its trailing dot.
func TestFunnelStart(t *testing.T) {
	for _, goos := range bothOS {
		t.Run(goos, func(t *testing.T) {
			h := newHarness(t, goos)
			ts := h.withTailscale()
			if code := funnelSetup(h); code != ExitOK {
				t.Fatalf("exit %d\n%s\n%s", code, h.stdout, h.stderr)
			}
			if got := h.tsMutating(); !reflect.DeepEqual(got, []string{tsEnable}) {
				t.Errorf("mutating tailscale calls = %q", got)
			}
			// Probe, re-check before the change, post-check, doctor's D8.
			want := []string{"status --json", "serve status --json", "serve status --json", tsEnable, "serve status --json", "serve status --json"}
			if got := h.tsCalls(); !reflect.DeepEqual(got, want) {
				t.Errorf("tailscale calls =\n%q\nwant\n%q", got, want)
			}
			st := h.state()
			wantT := TunnelState{Kind: "tailscale", StartedBySetup: true, HTTPSPort: 443, Path: "/webhook", Host: tsHost, Target: "http://127.0.0.1:18470/webhook"}
			if st.Tunnel != wantT {
				t.Errorf("tunnel = %+v", st.Tunnel)
			}
			if st.PublicURL != tsURL {
				t.Errorf("public URL = %q", st.PublicURL)
			}
			if !slices.Contains(st.AllowHosts, tsHost) {
				t.Errorf("allow hosts = %q", st.AllowHosts)
			}
			if !ts.funnel[tsHost+":443"] {
				t.Error("Funnel not on")
			}
			if !strings.Contains(h.stdout.String(), "tunnel: Funnel started") {
				t.Errorf("stdout:\n%s", h.stdout)
			}
		})
	}
}

// --port moves the target; the public side stays on 443.
func TestFunnelTargetFollowsPort(t *testing.T) {
	h := newHarness(t, "linux")
	h.withTailscale()
	if code := funnelSetup(h, "--port", "18999"); code != ExitOK {
		t.Fatalf("exit %d\n%s", code, h.stderr)
	}
	want := []string{"funnel --bg --yes --https=443 --set-path=/webhook http://127.0.0.1:18999/webhook"}
	if got := h.tsMutating(); !reflect.DeepEqual(got, want) {
		t.Errorf("mutating = %q", got)
	}
}

// Detection: S5 fails without a mutating call when the node cannot run a
// Funnel on 443, S6 is skipped and setup exits 1 after S8 and doctor.
func TestFunnelDetection(t *testing.T) {
	running := `"BackendState":"Running"`
	for _, tc := range []struct {
		name, status, want string
	}{
		{"not running", strings.Replace(tsStatusJSON, running, `"BackendState":"Stopped"`, 1), "tailscale is not running"},
		{"needs login", strings.Replace(tsStatusJSON, running, `"BackendState":"NeedsLogin"`, 1), "tailscale is not running"},
		{"no https", strings.Replace(tsStatusJSON, `"https":null,`, "", 1), "HTTPS certificates are off"},
		{"no funnel attribute", strings.Replace(tsStatusJSON, `"funnel":null,`, "", 1), "lacks the funnel node attribute"},
		{"443 not allowed", strings.Replace(tsStatusJSON, "ports=443,8443,10000", "ports=8443,10000", 1), "does not allow Funnel on port 443"},
		{"no MagicDNS name", strings.Replace(tsStatusJSON, `"DNSName":"`+tsHost+`."`, `"DNSName":""`, 1), "no MagicDNS name"},
		{"no self", `{"BackendState":"Running"}`, "no entry for this node"},
		{"bad json", `{"BackendState":`, "tailscale status --json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.status == tsStatusJSON {
				t.Fatal("replacement did not apply")
			}
			h := newHarness(t, "linux")
			ts := h.withTailscale()
			ts.status = tc.status
			code := funnelSetup(h, "--repo", "o/r")
			if code != ExitFailed {
				t.Errorf("exit %d", code)
			}
			if got := h.tsMutating(); len(got) != 0 {
				t.Errorf("mutating tailscale calls: %q", got)
			}
			out := h.stdout.String()
			if !strings.Contains(out, "tunnel: Funnel not started") || !strings.Contains(out, tc.want) {
				t.Errorf("stdout:\n%s", out)
			}
			if !strings.Contains(out, "webhooks: not created: the Funnel did not start") {
				t.Errorf("S6 not skipped:\n%s", out)
			}
			if len(h.sys.gh.hooks) != 0 {
				t.Error("a hook was created")
			}
			if h.state().Tunnel != (TunnelState{}) {
				t.Errorf("tunnel recorded: %+v", h.state().Tunnel)
			}
			if !h.sys.loaded {
				t.Error("S4 did not run")
			}
		})
	}
}

// The deprecated Capabilities list counts as well as CapMap.
func TestFunnelOldCapabilities(t *testing.T) {
	h := newHarness(t, "linux")
	ts := h.withTailscale()
	ts.status = `{"BackendState":"Running","Self":{"DNSName":"` + tsHost + `.","Capabilities":["https","funnel","https://tailscale.com/cap/funnel-ports?ports=443"]}}`
	if code := funnelSetup(h); code != ExitOK {
		t.Fatalf("exit %d\n%s", code, h.stdout)
	}
	if got := h.tsMutating(); !reflect.DeepEqual(got, []string{tsEnable}) {
		t.Errorf("mutating = %q", got)
	}
}

func TestPortListed(t *testing.T) {
	for list, want := range map[string]bool{
		"443": true, "443,8443,10000": true, "8443,10000": false, "1-1000": true,
		"444-500": false, "": false, "x,443": true, "4430": false,
	} {
		if got := portListed(list, 443); got != want {
			t.Errorf("portListed(%q) = %v", list, got)
		}
	}
}

// An empty serve config prints {} or null; both mean port 443 is free.
func TestFunnelEmptyServeStatus(t *testing.T) {
	for _, empty := range []string{"{}", "null", ""} {
		t.Run(empty, func(t *testing.T) {
			h := newHarness(t, "linux")
			ts := h.withTailscale()
			ts.emptyServe = empty
			if code := funnelSetup(h); code != ExitOK {
				t.Fatalf("exit %d\n%s", code, h.stdout)
			}
			if got := h.tsMutating(); !reflect.DeepEqual(got, []string{tsEnable}) {
				t.Errorf("mutating = %q", got)
			}
		})
	}
}

// Anything else on port 443 is refused with no mutating tailscale call:
// Funnel is on per host and port, so a handler beside another would
// publish both.
func TestFunnelRefusesTakenPort(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(ts *fakeTS)
	}{
		{"other path", func(ts *fakeTS) {
			ts.web[tsHost+":443"] = map[string]string{"/": "http://127.0.0.1:3000"}
			ts.tcp["443"] = true
		}},
		{"other path with funnel", func(ts *fakeTS) {
			ts.web[tsHost+":443"] = map[string]string{"/app": "http://127.0.0.1:3000"}
			ts.tcp["443"] = true
			ts.funnel[tsHost+":443"] = true
		}},
		{"tcp only", func(ts *fakeTS) { ts.tcp["443"] = true }},
		{"our path elsewhere", func(ts *fakeTS) {
			ts.web[tsHost+":443"] = map[string]string{"/webhook": "http://127.0.0.1:9999/webhook"}
			ts.tcp["443"] = true
			ts.funnel[tsHost+":443"] = true
		}},
		{"ours without funnel", func(ts *fakeTS) { ts.serveOurs(DefaultPort, false) }},
		{"foreground", func(ts *fakeTS) { ts.foreground = true }},
		{"funnel on another host", func(ts *fakeTS) { ts.funnel["other.example-tailnet.ts.net:443"] = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, "linux")
			ts := h.withTailscale()
			tc.setup(ts)
			before := ts.serveJSON()
			if code := funnelSetup(h); code != ExitFailed {
				t.Errorf("exit %d", code)
			}
			if got := h.tsMutating(); len(got) != 0 {
				t.Errorf("mutating tailscale calls: %q", got)
			}
			if ts.serveJSON() != before {
				t.Error("serve config changed")
			}
			if !strings.Contains(h.stdout.String(), "setup changes no serve config it did not make") {
				t.Errorf("stdout:\n%s", h.stdout)
			}
		})
	}
}

// Exit 0 is not success: the post-check reads the config back.
func TestFunnelPostCheck(t *testing.T) {
	t.Run("no handler", func(t *testing.T) {
		h := newHarness(t, "linux")
		ts := h.withTailscale()
		ts.enableNoop = true
		if code := funnelSetup(h); code != ExitFailed {
			t.Errorf("exit %d", code)
		}
		if got := h.tsMutating(); !reflect.DeepEqual(got, []string{tsEnable}) {
			t.Errorf("mutating = %q", got)
		}
		if !strings.Contains(h.stdout.String(), "exited 0, but serve status shows no Funnel") {
			t.Errorf("stdout:\n%s", h.stdout)
		}
		if h.state().Tunnel != (TunnelState{}) {
			t.Errorf("tunnel = %+v", h.state().Tunnel)
		}
	})
	t.Run("funnel off", func(t *testing.T) {
		// The handler went in without Funnel: setup removes its own handler.
		h := newHarness(t, "linux")
		ts := h.withTailscale()
		ts.enableNoFunnel = true
		if code := funnelSetup(h); code != ExitFailed {
			t.Errorf("exit %d", code)
		}
		if got := h.tsMutating(); !reflect.DeepEqual(got, []string{tsEnable, tsOff}) {
			t.Errorf("mutating = %q", got)
		}
		if len(ts.web) != 0 || len(ts.tcp) != 0 {
			t.Errorf("config left: %s", ts.serveJSON())
		}
		if h.state().Tunnel != (TunnelState{}) {
			t.Errorf("tunnel = %+v", h.state().Tunnel)
		}
	})
	t.Run("enable fails", func(t *testing.T) {
		h := newHarness(t, "linux")
		ts := h.withTailscale()
		ts.enableExit = 1
		if code := funnelSetup(h); code != ExitFailed {
			t.Errorf("exit %d", code)
		}
		if !strings.Contains(h.stdout.String(), "exited with status 1: Funnel is not enabled") {
			t.Errorf("stdout:\n%s", h.stdout)
		}
		if got := h.tsMutating(); !reflect.DeepEqual(got, []string{tsEnable}) {
			t.Errorf("mutating = %q", got)
		}
		if h.state().Tunnel != (TunnelState{}) {
			t.Errorf("tunnel = %+v", h.state().Tunnel)
		}
	})
}

// Every tailscale call is bounded; a hang fails S5 with the timeout.
func TestFunnelTimeouts(t *testing.T) {
	for _, kind := range []string{"status", "serve status", "funnel"} {
		t.Run(kind, func(t *testing.T) {
			h := newHarness(t, "linux")
			ts := h.withTailscale()
			ts.hang[kind] = true
			if code := funnelSetup(h); code != ExitFailed {
				t.Errorf("exit %d", code)
			}
			if !strings.Contains(h.stdout.String(), "tailscale did not finish within 10s") {
				t.Errorf("stdout:\n%s", h.stdout)
			}
			if kind != "funnel" {
				if got := h.tsMutating(); len(got) != 0 {
					t.Errorf("mutating = %q", got)
				}
			}
			if kind == "funnel" && h.state().Tunnel != (TunnelState{}) {
				t.Errorf("tunnel = %+v", h.state().Tunnel)
			}
		})
	}
}

// B6: a second run finds its own Funnel, makes no mutating call, leaves
// the state bytes alone and keeps the record setup's to remove.
func TestFunnelIdempotent(t *testing.T) {
	h := newHarness(t, "linux")
	h.withTailscale()
	if code := funnelSetup(h); code != ExitOK {
		t.Fatalf("first run: exit %d\n%s", code, h.stdout)
	}
	before := h.snapshot()
	h.sys.reset()
	h.stdout.Reset()
	if code := funnelSetup(h); code != ExitOK {
		t.Fatalf("second run: exit %d\n%s", code, h.stdout)
	}
	if got := h.mutatingCalls(); len(got) != 0 {
		t.Errorf("second run made mutating calls: %v", got)
	}
	if after := h.snapshot(); !reflect.DeepEqual(before, after) {
		t.Error("second run changed files")
	}
	if !strings.Contains(h.stdout.String(), "(saved)") {
		t.Errorf("stdout:\n%s", h.stdout)
	}
	h.sys.reset()
	if code := h.uninstall("--non-interactive", "--tunnel"); code != ExitOK {
		t.Fatalf("uninstall: exit %d\n%s", code, h.stderr)
	}
	if got := h.tsMutating(); !reflect.DeepEqual(got, []string{tsOff}) {
		t.Errorf("uninstall mutating = %q", got)
	}
}

// A Funnel already serving /webhook to the daemon is adopted, and
// uninstall leaves it with the command that removes it.
func TestFunnelAdopted(t *testing.T) {
	h := newHarness(t, "linux")
	ts := h.withTailscale()
	ts.serveOurs(DefaultPort, true)
	if code := funnelSetup(h); code != ExitOK {
		t.Fatalf("exit %d\n%s", code, h.stdout)
	}
	if got := h.tsMutating(); len(got) != 0 {
		t.Errorf("mutating = %q", got)
	}
	if tun := h.state().Tunnel; tun.Kind != "tailscale" || tun.StartedBySetup {
		t.Errorf("tunnel = %+v", tun)
	}
	h.sys.reset()
	h.stdout.Reset()
	if code := h.uninstall("--non-interactive", "--tunnel", "--secret"); code != ExitOK {
		t.Fatalf("uninstall: exit %d\n%s", code, h.stderr)
	}
	if got := h.tsCalls(); len(got) != 0 {
		t.Errorf("uninstall ran tailscale: %q", got)
	}
	if !strings.Contains(h.stdout.String(), "setup adopted it and did not start it. To remove it: tailscale "+tsOff) {
		t.Errorf("stdout:\n%s", h.stdout)
	}
	if exists(h.statePath()) {
		t.Error("state file kept for an adopted Funnel")
	}
}

// B5: a dry run makes only the two read-only tailscale calls and prints
// the enable argv.
func TestFunnelDryRun(t *testing.T) {
	h := newHarness(t, "linux")
	h.withTailscale()
	before := h.snapshot()
	if code := h.setup("--dry-run", "--start-tunnel", "tailscale"); code != ExitOK {
		t.Fatalf("exit %d\n%s", code, h.stderr)
	}
	for _, c := range h.sys.calls() {
		if !readOnly(c.cmd) {
			t.Errorf("dry run called %s", c)
		}
	}
	if got := h.tsCalls(); !reflect.DeepEqual(got, []string{"status --json", "serve status --json"}) {
		t.Errorf("tailscale calls = %q", got)
	}
	want := `tunnel: would run ["` + tsBin + `", "funnel", "--bg", "--yes", "--https=443", "--set-path=/webhook", "http://127.0.0.1:18470/webhook"]`
	if !strings.Contains(h.stdout.String(), want) {
		t.Errorf("stdout:\n%s", h.stdout)
	}
	if !strings.Contains(h.stdout.String(), tsHost) {
		t.Errorf("plan does not show the Funnel URL:\n%s", h.stdout)
	}
	if !reflect.DeepEqual(before, h.snapshot()) {
		t.Error("dry run changed files")
	}
}

// B7: no tailscale funnel call without --start-tunnel or a typed y.
func TestFunnelNeedsConsent(t *testing.T) {
	t.Run("non-interactive", func(t *testing.T) {
		h := newHarness(t, "linux")
		h.withTailscale()
		if code := h.setup("--non-interactive"); code != ExitOK {
			t.Fatalf("exit %d", code)
		}
		if got := h.tsCalls(); len(got) != 0 {
			t.Errorf("tailscale calls: %q", got)
		}
	})
	for _, answer := range []string{"", "n"} {
		t.Run("answer "+answer, func(t *testing.T) {
			h := newHarness(t, "linux")
			h.withTailscale()
			h.interactive(answer, "y", "", "y")
			h.setup()
			if got := h.tsCalls(); len(got) != 0 {
				t.Errorf("tailscale calls: %q", got)
			}
			if !strings.Contains(h.stderr.String(), "Tailscale Funnel? Anyone on the internet can then reach that path. [y/N]") {
				t.Errorf("no Funnel prompt:\n%s", h.stderr)
			}
		})
	}
	t.Run("eof", func(t *testing.T) {
		h := newHarness(t, "linux")
		h.withTailscale()
		h.env.StdinTTY = true
		h.setup()
		if got := h.tsCalls(); len(got) != 0 {
			t.Errorf("tailscale calls: %q", got)
		}
	})
	t.Run("y", func(t *testing.T) {
		h := newHarness(t, "linux")
		h.withTailscale()
		// Funnel, secret, service; the URL comes from the Funnel.
		h.interactive("y", "y", "y")
		if code := h.setup(); code != ExitOK {
			t.Fatalf("exit %d\n%s\n%s", code, h.stdout, h.stderr)
		}
		if got := h.tsMutating(); !reflect.DeepEqual(got, []string{tsEnable}) {
			t.Errorf("mutating = %q", got)
		}
	})
	t.Run("saved URL", func(t *testing.T) {
		// A rerun with a URL from another tunnel does not offer to replace it.
		h := newHarness(t, "linux")
		if code := h.setup("--non-interactive", "--public-url", "https://hooks.example.com/webhook"); code != ExitOK {
			t.Fatalf("first run: exit %d", code)
		}
		h.withTailscale()
		h.sys.reset()
		h.interactive("", "y")
		if code := h.setup(); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.stdout)
		}
		if got := h.tsCalls(); len(got) != 0 {
			t.Errorf("tailscale calls: %q", got)
		}
		if strings.Contains(h.stderr.String(), "Tailscale Funnel?") {
			t.Errorf("asked about Funnel:\n%s", h.stderr)
		}
		if h.state().PublicURL != "https://hooks.example.com/webhook" {
			t.Errorf("public URL = %q", h.state().PublicURL)
		}
	})
	t.Run("not on PATH", func(t *testing.T) {
		// Without tailscale there is no prompt, so other answers keep their
		// places.
		h := newHarness(t, "linux")
		h.interactive("y", "", "y")
		if code := h.setup(); code != ExitOK {
			t.Fatalf("exit %d", code)
		}
		if strings.Contains(h.stderr.String(), "Tailscale Funnel?") {
			t.Errorf("asked about Funnel:\n%s", h.stderr)
		}
	})
}

// --public-url must name the Funnel's URL; another one stops setup before
// it changes anything.
func TestFunnelPublicURL(t *testing.T) {
	t.Run("mismatch", func(t *testing.T) {
		h := newHarness(t, "linux")
		h.withTailscale()
		if code := funnelSetup(h, "--public-url", "https://hooks.example.com/webhook"); code != ExitUsage {
			t.Errorf("exit %d", code)
		}
		if got := h.mutatingCalls(); len(got) != 0 {
			t.Errorf("mutating calls: %v", got)
		}
		if exists(h.statePath()) {
			t.Error("state written")
		}
	})
	t.Run("match", func(t *testing.T) {
		h := newHarness(t, "linux")
		h.withTailscale()
		if code := funnelSetup(h, "--public-url", tsURL); code != ExitOK {
			t.Fatalf("exit %d\n%s", code, h.stdout)
		}
	})
	t.Run("not on PATH", func(t *testing.T) {
		h := newHarness(t, "linux")
		if code := funnelSetup(h); code != ExitFailed {
			t.Errorf("exit %d", code)
		}
		if !strings.Contains(h.stdout.String(), "tailscale is not on PATH") {
			t.Errorf("stdout:\n%s", h.stdout)
		}
		if h.state().PublicURL != "" {
			t.Errorf("public URL = %q", h.state().PublicURL)
		}
	})
}

// funneled is a Linux harness after setup started a Funnel.
func funneled(t *testing.T) (*harness, *fakeTS) {
	t.Helper()
	h := newHarness(t, "linux")
	ts := h.withTailscale()
	if code := funnelSetup(h); code != ExitOK {
		t.Fatalf("setup: exit %d\n%s", code, h.stdout)
	}
	h.stdout.Reset()
	h.stderr.Reset()
	h.sys.reset()
	return h, ts
}

// uninstall --tunnel removes only setup's handler, with the scoped off.
func TestUninstallTunnel(t *testing.T) {
	h, ts := funneled(t)
	ts.web[tsHost+":443"]["/other"] = "http://127.0.0.1:3000"
	if code := h.uninstall("--non-interactive", "--tunnel", "--secret"); code != ExitOK {
		t.Fatalf("exit %d\n%s\n%s", code, h.stdout, h.stderr)
	}
	if got := h.tsCalls(); !reflect.DeepEqual(got, []string{"status --json", "serve status --json", tsOff}) {
		t.Errorf("tailscale calls = %q", got)
	}
	if got := ts.web[tsHost+":443"]; !reflect.DeepEqual(got, map[string]string{"/other": "http://127.0.0.1:3000"}) {
		t.Errorf("handlers left = %v", got)
	}
	if exists(h.statePath()) {
		t.Error("state file left")
	}
}

// Without --tunnel the Funnel stays, and so does its record.
func TestUninstallTunnelLeft(t *testing.T) {
	h, _ := funneled(t)
	if code := h.uninstall("--non-interactive", "--secret"); code != ExitOK {
		t.Fatalf("exit %d", code)
	}
	if got := h.tsCalls(); len(got) != 0 {
		t.Errorf("tailscale calls: %q", got)
	}
	if !strings.Contains(h.stdout.String(), "(pass --tunnel to remove it)") {
		t.Errorf("stdout:\n%s", h.stdout)
	}
	if !h.state().Tunnel.StartedBySetup {
		t.Error("record dropped")
	}
	// Interactive: an empty answer is No.
	h.sys.reset()
	h.interactive("")
	h.uninstall()
	if got := h.tsMutating(); len(got) != 0 {
		t.Errorf("mutating: %q", got)
	}
	// A typed y removes it.
	h.interactive("y")
	if code := h.uninstall(); code != ExitOK {
		t.Fatalf("exit %d\n%s", code, h.stdout)
	}
	if got := h.tsMutating(); !reflect.DeepEqual(got, []string{tsOff}) {
		t.Errorf("mutating = %q", got)
	}
}

// A handler already gone, or changed, gets no off call.
func TestUninstallTunnelGoneOrChanged(t *testing.T) {
	t.Run("gone", func(t *testing.T) {
		h, ts := funneled(t)
		ts.web, ts.tcp, ts.funnel = map[string]map[string]string{}, map[string]bool{}, map[string]bool{}
		if code := h.uninstall("--non-interactive", "--tunnel", "--secret"); code != ExitOK {
			t.Fatalf("exit %d", code)
		}
		if got := h.tsMutating(); len(got) != 0 {
			t.Errorf("mutating: %q", got)
		}
		if !strings.Contains(h.stdout.String(), "is already gone") {
			t.Errorf("stdout:\n%s", h.stdout)
		}
		if exists(h.statePath()) {
			t.Error("state file left")
		}
	})
	t.Run("changed", func(t *testing.T) {
		h, ts := funneled(t)
		ts.web[tsHost+":443"]["/webhook"] = "http://127.0.0.1:9999/webhook"
		h.uninstall("--non-interactive", "--tunnel")
		if got := h.tsMutating(); len(got) != 0 {
			t.Errorf("mutating: %q", got)
		}
		if !strings.Contains(h.stdout.String(), "left it") {
			t.Errorf("stdout:\n%s", h.stdout)
		}
	})
	t.Run("renamed node", func(t *testing.T) {
		h, ts := funneled(t)
		ts.status = strings.Replace(tsStatusJSON, tsHost+".", "other.example-tailnet.ts.net.", 1)
		h.uninstall("--non-interactive", "--tunnel")
		if got := h.tsMutating(); len(got) != 0 {
			t.Errorf("mutating: %q", got)
		}
		if !strings.Contains(h.stdout.String(), "remove it with: tailscale "+tsOff) {
			t.Errorf("stdout:\n%s", h.stdout)
		}
	})
}

// A failed off stops uninstall before the service, keeping the record.
func TestUninstallTunnelFails(t *testing.T) {
	for _, tc := range []struct{ name, hang string }{{"off times out", "off"}, {"status times out", "serve status"}} {
		t.Run(tc.name, func(t *testing.T) {
			h, ts := funneled(t)
			ts.hang[tc.hang] = true
			if code := h.uninstall("--non-interactive", "--tunnel"); code != ExitFailed {
				t.Errorf("exit %d", code)
			}
			if !h.sys.loaded {
				t.Error("service removed after the tunnel failed")
			}
			if !h.state().Tunnel.StartedBySetup {
				t.Error("record dropped")
			}
			if !strings.Contains(h.stdout.String(), "did not finish within 10s") {
				t.Errorf("stdout:\n%s", h.stdout)
			}
		})
	}
	t.Run("tailscale gone", func(t *testing.T) {
		h, _ := funneled(t)
		h.tailscale = false
		if code := h.uninstall("--non-interactive", "--tunnel"); code != ExitFailed {
			t.Errorf("exit %d", code)
		}
		if !h.sys.loaded {
			t.Error("service removed")
		}
	})
}

// An uninstall dry run makes no tailscale call and prints the off argv.
func TestUninstallTunnelDryRun(t *testing.T) {
	h, _ := funneled(t)
	before := h.snapshot()
	if code := h.uninstall("--dry-run", "--tunnel"); code != ExitOK {
		t.Fatalf("exit %d", code)
	}
	if got := h.tsCalls(); len(got) != 0 {
		t.Errorf("tailscale calls: %q", got)
	}
	want := `would: tunnel: run ["` + tsBin + `", "serve", "--https=443", "--set-path=/webhook", "off"]`
	if !strings.Contains(h.stdout.String(), want) {
		t.Errorf("stdout:\n%s", h.stdout)
	}
	if !reflect.DeepEqual(before, h.snapshot()) {
		t.Error("dry run changed files")
	}
}

// D8 warns when the Funnel setup recorded no longer serves /webhook.
func TestDoctorFunnel(t *testing.T) {
	h, ts := funneled(t)
	if c := check(t, h.report(), "D8"); c.Status != StatusOK {
		t.Errorf("D8 = %+v", c)
	}
	delete(ts.funnel, tsHost+":443")
	c := check(t, h.report(), "D8")
	if c.Status != StatusWarn || !strings.Contains(c.Detail, "no longer serves") || !strings.Contains(c.Fix, "--start-tunnel tailscale") {
		t.Errorf("D8 = %+v", c)
	}
	h.tailscale = false
	if c := check(t, h.report(), "D8"); c.Status != StatusWarn || !strings.Contains(c.Detail, "cannot be checked") {
		t.Errorf("D8 = %+v", c)
	}
	for _, c := range h.sys.calls() {
		if c.cmd.Path == tsBin && !readOnly(c.cmd) {
			t.Errorf("doctor called %s", c)
		}
	}
}

// The state file of a setup without a tunnel keeps its old bytes.
func TestTunnelStateOmitsEmpty(t *testing.T) {
	h := newHarness(t, "linux")
	if code := h.setup("--non-interactive"); code != ExitOK {
		t.Fatal(code)
	}
	b, err := os.ReadFile(h.statePath())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"tunnel": {
    "kind": "",
    "started_by_setup": false
  }`) {
		t.Errorf("state:\n%s", b)
	}
}
