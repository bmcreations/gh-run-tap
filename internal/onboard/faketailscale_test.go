package onboard

import (
	"encoding/json"
	"strings"

	"github.com/bmcreations/gh-run-tap/internal/sysexec"
)

// tsBin is where the harness puts tailscale on PATH.
const tsBin = "/usr/local/bin/tailscale"

// tsHost is the fake node's MagicDNS name. tailscale prints it with a
// trailing dot in status and without one in serve status.
const tsHost = "node.example-tailnet.ts.net"

// tsStatusJSON is tailscale status --json for a running node with HTTPS
// certificates and the funnel node attribute, trimmed to what setup reads.
const tsStatusJSON = `{"BackendState":"Running","CurrentTailnet":{"Name":"example-tailnet","MagicDNSSuffix":"example-tailnet.ts.net","MagicDNSEnabled":true},"Self":{"DNSName":"` + tsHost + `.","HostName":"node","CapMap":{"https":null,"funnel":null,"https://tailscale.com/cap/funnel-ports?ports=443,8443,10000":null}}}`

// fakeTS models the tailscale CLI calls setup, uninstall and doctor make,
// and the serve config they change.
type fakeTS struct {
	// status is what status --json prints.
	status string
	// web maps host:port to path to proxy target; tcp and funnel are the
	// TCP and AllowFunnel entries.
	web    map[string]map[string]string
	tcp    map[string]bool
	funnel map[string]bool
	// foreground, when set, adds a Foreground session.
	foreground bool
	// emptyServe is what serve status --json prints for an empty config:
	// "{}" or "null".
	emptyServe string
	// enableNoop makes funnel exit 0 and change nothing, as it can after
	// printing a consent URL. enableNoFunnel adds the handler with Funnel
	// off. enableExit fails it with that code; enableDenied fails it as
	// tailscaled does for a user without operator rights, after the reads
	// succeeded.
	enableNoop, enableNoFunnel, enableDenied bool
	enableExit                               int
	// offNoop makes off exit 0 and leave the handler.
	offNoop bool
	// hang names calls that time out: "status", "serve status", "funnel"
	// or "off".
	hang map[string]bool
}

func newFakeTS() *fakeTS {
	return &fakeTS{
		status:     tsStatusJSON,
		web:        map[string]map[string]string{},
		tcp:        map[string]bool{},
		funnel:     map[string]bool{},
		emptyServe: "{}",
		hang:       map[string]bool{},
	}
}

// withTailscale puts tailscale on PATH, backed by a fresh fakeTS.
func (h *harness) withTailscale() *fakeTS {
	h.tailscale = true
	h.sys.ts = newFakeTS()
	return h.sys.ts
}

// serveOurs puts the handler setup makes for port in the config.
func (f *fakeTS) serveOurs(port int, funnel bool) {
	hp := tsHost + ":443"
	f.web[hp] = map[string]string{"/webhook": funnelTarget(port)}
	f.tcp["443"] = true
	if funnel {
		f.funnel[hp] = true
	}
}

// tsRead reports whether c is one of the two read-only tailscale calls.
func tsRead(c sysexec.Cmd) bool {
	s := strings.Join(c.Args, " ")
	return s == "status --json" || s == "serve status --json"
}

func tsKind(c sysexec.Cmd) string {
	a := c.Args
	switch {
	case strings.Join(a, " ") == "status --json":
		return "status"
	case strings.Join(a, " ") == "serve status --json":
		return "serve status"
	case len(a) > 0 && a[0] == "funnel":
		return "funnel"
	case len(a) > 0 && a[len(a)-1] == "off":
		return "off"
	}
	return ""
}

func (f *fakeTS) hangs(c sysexec.Cmd) bool { return f.hang[tsKind(c)] }

func (f *fakeTS) serveJSON() string {
	if len(f.web) == 0 && len(f.tcp) == 0 && len(f.funnel) == 0 && !f.foreground {
		return f.emptyServe
	}
	type handler struct{ Proxy string }
	out := map[string]any{}
	if len(f.tcp) > 0 {
		tcp := map[string]any{}
		for p := range f.tcp {
			tcp[p] = map[string]bool{"HTTPS": true}
		}
		out["TCP"] = tcp
	}
	if len(f.web) > 0 {
		web := map[string]any{}
		for hp, hs := range f.web {
			m := map[string]handler{}
			for p, t := range hs {
				m[p] = handler{Proxy: t}
			}
			web[hp] = map[string]any{"Handlers": m}
		}
		out["Web"] = web
	}
	if len(f.funnel) > 0 {
		out["AllowFunnel"] = f.funnel
	}
	if f.foreground {
		out["Foreground"] = map[string]any{"session-1": map[string]any{}}
	}
	b, _ := json.Marshal(out)
	return string(b)
}

// reply answers c; ok is false for a call the fake does not know.
func (f *fakeTS) reply(c sysexec.Cmd) (sysexec.Result, bool) {
	a := c.Args
	hp := tsHost + ":443"
	switch tsKind(c) {
	case "status":
		return sysexec.Result{Stdout: []byte(f.status + "\n")}, true
	case "serve status":
		return sysexec.Result{Stdout: []byte(f.serveJSON() + "\n")}, true
	case "funnel":
		if len(a) != 6 || strings.Join(a[:5], " ") != "funnel --bg --yes --https=443 --set-path=/webhook" {
			return sysexec.Result{}, false
		}
		if f.enableDenied {
			return sysexec.Result{ExitCode: 1, Stderr: []byte("sending serve config: Access denied: serve config denied")}, true
		}
		if f.enableExit != 0 {
			return sysexec.Result{ExitCode: f.enableExit, Stderr: []byte("Funnel is not enabled on your tailnet.")}, true
		}
		if f.enableNoop {
			return sysexec.Result{Stdout: []byte("To enable, visit:\n\n         https://login.tailscale.com/f/funnel?node=example\n")}, true
		}
		if f.web[hp] == nil {
			f.web[hp] = map[string]string{}
		}
		f.web[hp]["/webhook"] = a[5]
		f.tcp["443"] = true
		if !f.enableNoFunnel {
			f.funnel[hp] = true
		}
		return sysexec.Result{}, true
	case "off":
		if strings.Join(a, " ") != "serve --https=443 --set-path=/webhook off" {
			return sysexec.Result{}, false
		}
		if _, ok := f.web[hp]["/webhook"]; !ok {
			return sysexec.Result{ExitCode: 1, Stderr: []byte("error: failed to remove web serve: handler does not exist")}, true
		}
		if f.offNoop {
			return sysexec.Result{}, true
		}
		delete(f.web[hp], "/webhook")
		if len(f.web[hp]) == 0 {
			delete(f.web, hp)
			delete(f.tcp, "443")
			delete(f.funnel, hp)
		}
		return sysexec.Result{}, true
	}
	return sysexec.Result{}, false
}
