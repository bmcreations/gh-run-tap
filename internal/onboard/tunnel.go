package onboard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/bmcreations/gh-run-tap/internal/sysexec"
)

// ---- S5: Tailscale Funnel ---------------------------------------------
//
// Setup publishes only the /webhook path on HTTPS port 443 and removes
// only that handler (choice 11.8). The tailscale CLI calls are, at
// v1.104.7:
//
//	tailscale status --json                  read: BackendState, Self.DNSName, Self.CapMap
//	tailscale serve status --json            read: TCP, Web, AllowFunnel, Foreground
//	tailscale funnel --bg --yes --https=443 --set-path=/webhook <target>
//	tailscale serve --https=443 --set-path=/webhook off
//
// The target keeps /webhook because Funnel strips the mount path before it
// proxies. Setup never runs tailscale reset, which clears the whole serve
// config, nor an off without --set-path, which clears every mount on the
// port.

// TunnelTailscale is --start-tunnel's only value and TunnelState.Kind for a
// Funnel.
const TunnelTailscale = "tailscale"

// FunnelHTTPSPort is the public port setup publishes on. Funnel listens
// only on 443, 8443 and 10000; GitHub delivers to 443 for an https URL
// with no port.
const FunnelHTTPSPort = 443

// funnelPortsCap prefixes the CapMap key that lists the Funnel ports the
// tailnet policy allows.
const funnelPortsCap = "https://tailscale.com/cap/funnel-ports?ports="

// tailscalePath finds tailscale on PATH.
func tailscalePath(e *Env) (string, error) {
	p, err := e.LookPath("tailscale")
	if err != nil {
		return "", errors.New("tailscale is not on PATH; install Tailscale and run tailscale up")
	}
	if !filepath.IsAbs(p) {
		return "", fmt.Errorf("tailscale resolved to %s, which is not an absolute path", p)
	}
	return p, nil
}

type tailscale struct {
	e    *Env
	path string
}

func (t tailscale) cmd(args ...string) sysexec.Cmd {
	return sysexec.Cmd{Path: t.path, Args: args}
}

// funnelTarget is the local URL the Funnel proxies to.
func funnelTarget(port int) string {
	return "http://127.0.0.1:" + strconv.Itoa(port) + WebhookPath
}

func (t tailscale) enableCmd(target string) sysexec.Cmd {
	return t.cmd("funnel", "--bg", "--yes", "--https="+strconv.Itoa(FunnelHTTPSPort), "--set-path="+WebhookPath, target)
}

// enableCommand is enableCmd as a user types it.
func enableCommand(target string) string {
	return fmt.Sprintf("tailscale funnel --bg --https=%d --set-path=%s %s", FunnelHTTPSPort, WebhookPath, target)
}

// offCmd removes the /webhook handler on port 443 and nothing else.
// tailscale drops the port's TCP and AllowFunnel entries only when no
// handler is left on it.
func (t tailscale) offCmd() sysexec.Cmd {
	return t.cmd("serve", "--https="+strconv.Itoa(FunnelHTTPSPort), "--set-path="+WebhookPath, "off")
}

// offCommand is offCmd as a user types it.
func offCommand() string {
	return fmt.Sprintf("tailscale serve --https=%d --set-path=%s off", FunnelHTTPSPort, WebhookPath)
}

func (t tailscale) runJSON(ctx context.Context, v any, args ...string) error {
	c := t.cmd(args...)
	res, err := t.e.run(ctx, c)
	if err != nil || res.ExitCode != 0 {
		return toolError(c, res, err)
	}
	b := bytes.TrimSpace(res.Stdout)
	if len(b) == 0 || string(b) == "null" {
		return nil
	}
	if err := json.Unmarshal(b, v); err != nil {
		return fmt.Errorf("tailscale %s: %v", strings.Join(args, " "), err)
	}
	return nil
}

// tsStatus is the part of tailscale status --json setup reads.
type tsStatus struct {
	BackendState string
	Self         *struct {
		DNSName      string
		CapMap       map[string]json.RawMessage
		Capabilities []string
	}
}

// host checks that this node can run a Funnel on port 443 and returns its
// MagicDNS name without the trailing dot.
func (t tailscale) host(ctx context.Context) (string, error) {
	st, err := t.status(ctx)
	if err != nil {
		return "", err
	}
	caps := map[string]bool{}
	for k := range st.Self.CapMap {
		caps[k] = true
	}
	// Capabilities is the older, deprecated list of the same names.
	for _, k := range st.Self.Capabilities {
		caps[k] = true
	}
	if !caps["https"] {
		return "", errors.New("HTTPS certificates are off for this tailnet; turn them on in the admin console's DNS page")
	}
	if !caps["funnel"] {
		return "", errors.New("this node lacks the funnel node attribute; add it under nodeAttrs in the tailnet policy file")
	}
	allowed := false
	for k := range caps {
		if p, ok := strings.CutPrefix(k, funnelPortsCap); ok && portListed(p, FunnelHTTPSPort) {
			allowed = true
		}
	}
	if !allowed {
		return "", fmt.Errorf("the tailnet policy does not allow Funnel on port %d", FunnelHTTPSPort)
	}
	host := st.dnsName()
	if host == "" {
		return "", errors.New("this node has no MagicDNS name; turn on MagicDNS for the tailnet")
	}
	return host, nil
}

// status runs tailscale status --json and checks the node is up.
func (t tailscale) status(ctx context.Context) (tsStatus, error) {
	var st tsStatus
	if err := t.runJSON(ctx, &st, "status", "--json"); err != nil {
		return st, err
	}
	if st.BackendState != "Running" {
		return st, fmt.Errorf("tailscale is not running (state %q); run tailscale up", st.BackendState)
	}
	if st.Self == nil {
		return st, errors.New("tailscale status has no entry for this node")
	}
	return st, nil
}

// dnsName is the node's MagicDNS name without the trailing dot.
func (st tsStatus) dnsName() string {
	if st.Self == nil {
		return ""
	}
	return strings.ToLower(strings.TrimSuffix(st.Self.DNSName, "."))
}

// portListed reports whether port is in a comma list of ports and ranges
// such as "443,8443,10000" or "8000-9000".
func portListed(list string, port int) bool {
	for _, f := range strings.Split(list, ",") {
		lo, hi, isRange := strings.Cut(strings.TrimSpace(f), "-")
		a, err := strconv.Atoi(lo)
		if err != nil {
			continue
		}
		b := a
		if isRange {
			if b, err = strconv.Atoi(hi); err != nil {
				continue
			}
		}
		if a <= port && port <= b {
			return true
		}
	}
	return false
}

// serveConfig is the part of tailscale serve status --json setup reads. An
// empty config prints {} or null.
type serveConfig struct {
	TCP map[string]json.RawMessage
	Web map[string]struct {
		Handlers map[string]struct{ Proxy string }
	}
	AllowFunnel map[string]bool
	Foreground  map[string]json.RawMessage
}

func (t tailscale) serveStatus(ctx context.Context) (serveConfig, error) {
	var c serveConfig
	err := t.runJSON(ctx, &c, "serve", "status", "--json")
	return c, err
}

// hostPort is the Web and AllowFunnel key for host on port 443.
func hostPort(host string) string { return host + ":" + strconv.Itoa(FunnelHTTPSPort) }

// proxy returns what the /webhook handler on host:443 proxies to, or "".
func (c serveConfig) proxy(host string) string {
	for k, w := range c.Web {
		if strings.EqualFold(k, hostPort(host)) {
			return strings.TrimSuffix(w.Handlers[WebhookPath].Proxy, "/")
		}
	}
	return ""
}

func (c serveConfig) funnelOn(host string) bool {
	for k, on := range c.AllowFunnel {
		if strings.EqualFold(k, hostPort(host)) && on {
			return true
		}
	}
	return false
}

// serves reports whether /webhook on host:443 proxies to target with
// Funnel on.
func (c serveConfig) serves(host, target string) bool {
	return c.proxy(host) == target && c.funnelOn(host)
}

// funnelUse is what port 443 holds.
type funnelUse int

const (
	// funnelFree: nothing serves on port 443.
	funnelFree funnelUse = iota
	// funnelOurs: /webhook proxies to the daemon with Funnel on. Other
	// handlers on 443 do not matter: Funnel already publishes the port,
	// so adopting the handler publishes nothing new.
	funnelOurs
	// funnelTaken: anything else. Setup changes nothing: Funnel is turned
	// on per host and port, so adding a handler beside another would
	// publish both.
	funnelTaken
	// funnelMoved: the Funnel setup started proxies to the target it
	// recorded, and --port has changed the daemon's. S5 points the same
	// /webhook handler at the new target after S4.
	funnelMoved
)

func (c serveConfig) use(host, target string) (funnelUse, string) {
	if len(c.Foreground) > 0 {
		return funnelTaken, "a foreground tailscale serve or funnel session is running"
	}
	if c.serves(host, target) {
		return funnelOurs, ""
	}
	p := ":" + strconv.Itoa(FunnelHTTPSPort)
	if _, ok := c.TCP[strconv.Itoa(FunnelHTTPSPort)]; ok {
		return funnelTaken, fmt.Sprintf("port %d already has a tailscale serve config", FunnelHTTPSPort)
	}
	for k := range c.Web {
		if strings.HasSuffix(k, p) {
			return funnelTaken, fmt.Sprintf("%s already has a tailscale serve handler", k)
		}
	}
	for k := range c.AllowFunnel {
		if strings.HasSuffix(k, p) {
			return funnelTaken, fmt.Sprintf("%s already has a Funnel setting", k)
		}
	}
	return funnelFree, ""
}

// tunnelProbe is S5's read-only half, run in S1 so S3 can record the
// Funnel's URL and a mismatch with --public-url stops setup before it
// changes anything.
type tunnelProbe struct {
	ts     tailscale
	host   string
	target string
	use    funnelUse
	// from is the target a funnelMoved handler proxies to now.
	from string
}

// probeTunnel runs tailscale status --json and serve status --json.
func (s *setupRun) probeTunnel(ctx context.Context) (*tunnelProbe, error) {
	path, err := tailscalePath(s.e)
	if err != nil {
		return nil, err
	}
	p := &tunnelProbe{ts: tailscale{e: s.e, path: path}, target: funnelTarget(s.o.port)}
	if p.host, err = p.ts.host(ctx); err != nil {
		return nil, err
	}
	cfg, err := p.ts.serveStatus(ctx)
	if err != nil {
		return nil, err
	}
	// The Funnel recorded still proxies to the old port.
	rec := s.st.Tunnel
	if rec.Kind == TunnelTailscale && rec.Host == p.host && rec.Target != p.target && len(cfg.Foreground) == 0 && cfg.serves(p.host, rec.Target) {
		if !rec.StartedBySetup {
			return nil, fmt.Errorf("the Funnel setup adopted proxies to %s, not %s, and setup changes no Funnel it did not start. To move it, run: %s", rec.Target, p.target, enableCommand(p.target))
		}
		p.use, p.from = funnelMoved, rec.Target
		return p, nil
	}
	var why string
	if p.use, why = cfg.use(p.host, p.target); p.use == funnelTaken {
		return nil, fmt.Errorf("%s; setup changes no serve config it did not make. Free port %d or pass --public-url with your own tunnel", why, FunnelHTTPSPort)
	}
	return p, nil
}

// funnelURL is the public URL of a Funnel on host.
func funnelURL(host string) string { return "https://" + host + WebhookPath }

// tunnelPreflight decides whether S5 runs, probes tailscale and sets the
// public URL S3 records. It returns ExitUsage when --public-url names
// another URL. A failed probe fails S5, which skips S6.
func (s *setupRun) tunnelPreflight(ctx context.Context) int {
	rec := s.st.Tunnel
	if s.o.startTunnel == "" && rec.Kind == TunnelTailscale && rec.Target != "" && rec.Target != funnelTarget(s.o.port) {
		url := s.o.publicURL
		if url == "" {
			url = s.st.PublicURL
		}
		// A move records the Funnel's URL, so it is offered only while the
		// Funnel carries the public URL.
		if rec.StartedBySetup && carriesURL(rec, url) && s.interactive() {
			yes := s.ask.ask(fmt.Sprintf("The Funnel setup started proxies to %s. Point it at %s?", rec.Target, funnelTarget(s.o.port)), false)
			if ctx.Err() != nil {
				return s.stopped(ctx)
			}
			if yes {
				s.o.startTunnel = TunnelTailscale
			}
		}
		if s.o.startTunnel == "" {
			s.note("tunnel: %s", s.staleFunnel(rec, url))
		}
	}
	if s.o.startTunnel == "" && s.interactive() && s.o.publicURL == "" && s.st.PublicURL == "" && rec.Kind == "" {
		if _, err := tailscalePath(s.e); err == nil {
			yes := s.ask.ask(fmt.Sprintf("Publish %s on this machine's tailnet name with Tailscale Funnel? Anyone on the internet can then reach that path.", WebhookPath), false)
			if ctx.Err() != nil {
				return s.stopped(ctx)
			}
			if yes {
				s.o.startTunnel = TunnelTailscale
			}
		}
	}
	if s.o.startTunnel == "" {
		return -1
	}
	p, err := s.probeTunnel(ctx)
	if err != nil {
		s.tunnelFail("tunnel: Funnel not started: %v", err)
		return -1
	}
	want, err := parsePublicURL(funnelURL(p.host))
	if err != nil {
		s.tunnelFail("tunnel: Funnel not started: its URL %s: %v", funnelURL(p.host), err)
		return -1
	}
	if s.o.publicURL != "" && s.o.publicURL != want {
		return usageError(s.e.Stderr, "setup", "--public-url %s is not the Funnel's URL %s; drop --public-url or pass that one", displayURL(s.o.publicURL), displayURL(want))
	}
	s.o.publicURL = want
	s.tunnel = p
	return -1
}

// moveCommand is the setup command that points the Funnel setup started
// at the daemon on port.
func moveCommand(port int) string {
	c := "gh-run-tap setup --start-tunnel tailscale"
	if port != DefaultPort {
		c += " --port " + strconv.Itoa(port)
	}
	return c
}

// carriesURL reports whether url, the public URL webhooks go to, is the
// URL of the Funnel rec records. An empty url has nothing to replace.
func carriesURL(rec TunnelState, url string) bool {
	return url == "" || sameURL(url, funnelURL(rec.Host))
}

// removeCommand is the command that removes the Funnel rec records.
func removeCommand(rec TunnelState) string {
	if rec.StartedBySetup {
		return "gh-run-tap uninstall --tunnel"
	}
	return offCommand()
}

// staleFunnel says that rec, a Funnel left on its old target, no longer
// matches the daemon on --port, and how to fix it. When url, the public
// URL, is not the Funnel's, moving it would replace url, so the fix is to
// remove it.
func (s *setupRun) staleFunnel(rec TunnelState, url string) string {
	want := funnelTarget(s.o.port)
	if !carriesURL(rec, url) {
		return fmt.Sprintf("the Funnel on %s proxies to %s, not %s, and no longer carries the public URL %s; left it. To remove it: %s", displayURL(funnelURL(rec.Host)), rec.Target, want, displayURL(url), removeCommand(rec))
	}
	if !rec.StartedBySetup {
		return fmt.Sprintf("the Funnel setup adopted proxies to %s, not %s; setup changes no Funnel it did not start. To move it, run: %s", rec.Target, want, enableCommand(want))
	}
	return fmt.Sprintf("the Funnel setup started proxies to %s, not %s; left it. To move it, run: %s. To remove it: gh-run-tap uninstall --tunnel", rec.Target, want, moveCommand(s.o.port))
}

func (s *setupRun) tunnelFail(format string, a ...any) {
	s.tunnelFailed = true
	s.note(format, a...)
}

// tunnelStep is S5, which runs before S3 so a Funnel that does not start
// never has its URL recorded. It adopts a Funnel that already serves
// /webhook, or starts one on a free port 443 and checks it took. Moving a
// Funnel to a new port waits for tunnelMoveStep, after S4.
func (s *setupRun) tunnelStep(ctx context.Context) int {
	p := s.tunnel
	if p == nil || p.use == funnelMoved {
		return ExitOK
	}
	rec := TunnelState{Kind: TunnelTailscale, HTTPSPort: FunnelHTTPSPort, Path: WebhookPath, Host: p.host, Target: p.target}
	if p.use == funnelOurs {
		prev := s.st.Tunnel
		if prev.Kind == TunnelTailscale && prev.Host == p.host && prev.Target == p.target {
			// A rerun keeps the record, so a Funnel setup started stays
			// setup's to stop.
			s.note("tunnel: Funnel serves %s (saved)", displayURL(funnelURL(p.host)))
			return ExitOK
		}
		// A move cut short after the enable left setup's handler on the
		// new target; it stays setup's to stop.
		moved := prev.Kind == TunnelTailscale && prev.Host == p.host && prev.Path == WebhookPath && prev.StartedBySetup
		rec.StartedBySetup = moved
		s.st.Tunnel = rec
		if err := s.saveState(); err != nil {
			return s.fail("%v", err)
		}
		if moved {
			s.note("tunnel: Funnel serves %s and proxies to %s; recorded the new target", displayURL(funnelURL(p.host)), p.target)
			return ExitOK
		}
		s.note("tunnel: Funnel already serves %s; adopted, so uninstall leaves it", displayURL(funnelURL(p.host)))
		return ExitOK
	}
	enable := p.ts.enableCmd(p.target)
	if s.o.dryRun {
		s.plan("tunnel: would run %s", describe(enable))
		return ExitOK
	}
	// Port 443 was free at S1; check again just before the change.
	cfg, err := p.ts.serveStatus(ctx)
	if err != nil {
		s.tunnelFail("tunnel: Funnel not started: %v", err)
		return ExitOK
	}
	if use, why := cfg.use(p.host, p.target); use != funnelFree {
		s.tunnelFail("tunnel: Funnel not started: %s", why)
		return ExitOK
	}
	// The record goes first, so a crash after the call still leaves
	// uninstall what it needs.
	rec.StartedBySetup = true
	s.st.Tunnel = rec
	if err := s.saveState(); err != nil {
		return s.fail("%v", err)
	}
	res, err := s.e.run(ctx, enable)
	var why error
	if err != nil || res.ExitCode != 0 {
		why = toolError(enable, res, err)
	} else if cfg, err := p.ts.serveStatus(ctx); err != nil {
		why = fmt.Errorf("checking the Funnel: %v", err)
	} else if use, _ := cfg.use(p.host, p.target); use != funnelOurs {
		// tailscale can exit 0 after printing a consent URL or with
		// Funnel off, so only the config shows it took.
		why = fmt.Errorf("%s exited 0, but serve status shows no Funnel on %s%s", filepath.Base(enable.Path), hostPort(p.host), WebhookPath)
	}
	if why == nil {
		s.note("tunnel: Funnel started; %s proxies to %s", displayURL(funnelURL(p.host)), p.target)
		return ExitOK
	}
	s.rollbackTunnel(ctx, p)
	s.tunnelFail("tunnel: Funnel not started: %v", why)
	return ExitOK
}

// tunnelMoveStep is S5 for a Funnel setup started whose target --port
// changed. It runs after S4, so the handler moves only once the daemon
// listens on the new port. The enable replaces the /webhook handler in
// place; Funnel is already on for host:443, so nothing new is published.
// The record keeps the old target until the read-back shows the new one.
func (s *setupRun) tunnelMoveStep(ctx context.Context) int {
	p := s.tunnel
	if p == nil || p.use != funnelMoved {
		return ExitOK
	}
	// A recorded daemon on another port keeps its Funnel, even with --no-service.
	svc := s.st.Service
	if s.o.dryRun && !s.o.noService {
		// S4's dry run records nothing; the real run records the service
		// on --port.
		svc = &ServiceState{Port: s.o.port}
	}
	if (svc != nil && svc.Port != s.o.port) || (svc == nil && !s.o.noService) {
		s.note("tunnel: left the Funnel proxying to %s: the service is not on port %d", p.from, s.o.port)
		return ExitOK
	}
	enable := p.ts.enableCmd(p.target)
	if s.o.dryRun {
		s.plan("tunnel: would run %s, moving the Funnel from %s", describe(enable), p.from)
		return ExitOK
	}
	cfg, err := p.ts.serveStatus(ctx)
	if err != nil {
		s.tunnelFail("tunnel: Funnel not moved: %v", err)
		return ExitOK
	}
	if len(cfg.Foreground) > 0 || !cfg.serves(p.host, p.from) {
		s.tunnelFail("tunnel: Funnel not moved: %s%s no longer proxies to %s with Funnel on", hostPort(p.host), WebhookPath, p.from)
		return ExitOK
	}
	res, err := s.e.run(ctx, enable)
	var why error
	if err != nil || res.ExitCode != 0 {
		why = toolError(enable, res, err)
	} else if cfg, err := p.ts.serveStatus(ctx); err != nil {
		why = fmt.Errorf("checking the Funnel: %v", err)
	} else if !cfg.serves(p.host, p.target) {
		why = fmt.Errorf("%s exited 0, but serve status shows no Funnel on %s%s to %s", filepath.Base(enable.Path), hostPort(p.host), WebhookPath, p.target)
	}
	if why == nil {
		s.st.Tunnel.Target = p.target
		if err := s.saveState(); err != nil {
			return s.fail("%v", err)
		}
		s.note("tunnel: Funnel moved; %s proxies to %s, not %s", displayURL(funnelURL(p.host)), p.target, p.from)
		return ExitOK
	}
	// The handler stays setup's: record the target it proxies to now, so
	// uninstall --tunnel can still remove it.
	if cfg, err := p.ts.serveStatus(ctx); err == nil && cfg.proxy(p.host) == p.target {
		s.st.Tunnel.Target = p.target
		if err := s.saveState(); err != nil {
			s.e.logf("gh-run-tap setup: %v", err)
		}
	}
	s.tunnelFail("tunnel: Funnel not moved: %v", why)
	return ExitOK
}

// rollbackTunnel removes a /webhook handler the failed enable left behind
// (port 443 was free before it ran, so any handler there is setup's) and
// clears the record.
func (s *setupRun) rollbackTunnel(ctx context.Context, p *tunnelProbe) {
	cfg, err := p.ts.serveStatus(ctx)
	if err != nil {
		s.note("tunnel: could not check for a half-made Funnel: %v; the record stays so uninstall --tunnel can remove it", err)
		return
	}
	if cfg.proxy(p.host) == p.target {
		off := p.ts.offCmd()
		if res, err := s.e.run(ctx, off); err != nil || res.ExitCode != 0 {
			s.note("tunnel: could not remove the half-made Funnel: %v; the record stays so uninstall --tunnel can remove it", toolError(off, res, err))
			return
		}
	}
	s.st.Tunnel = TunnelState{}
	if err := s.saveState(); err != nil {
		s.e.logf("gh-run-tap setup: %v", err)
	}
}

// ---- uninstall --tunnel -----------------------------------------------

// tunnel removes the /webhook handler of a Funnel setup started, after
// checking it still proxies to the daemon on this node's name. An adopted
// Funnel is left, with the command that removes it.
func (u *uninstallRun) tunnel(ctx context.Context) {
	t := u.st.Tunnel
	switch {
	case t.Kind == "":
		return
	case t.Kind != TunnelTailscale:
		u.note("tunnel: left a %s tunnel; uninstall removes only a Tailscale Funnel", t.Kind)
		return
	case !t.StartedBySetup:
		u.note("tunnel: left the Funnel on %s: setup adopted it and did not start it. To remove it: %s", displayURL(funnelURL(t.Host)), offCommand())
		return
	}
	want := u.o.tunnel
	if !want && u.interactive() {
		want = u.ask.ask(fmt.Sprintf("Remove the Funnel setup started on %s?", displayURL(funnelURL(t.Host))), false)
		if ctx.Err() != nil {
			return
		}
	}
	if !want {
		u.note("tunnel: left the Funnel on %s (pass --tunnel to remove it)", displayURL(funnelURL(t.Host)))
		return
	}
	path, err := tailscalePath(u.e)
	if err != nil {
		u.note("tunnel: cannot remove the Funnel on %s: %v", displayURL(funnelURL(t.Host)), err)
		if u.o.dryRun {
			u.note("tunnel: the real run would stop here, before the service and the secret")
			u.halted = true
			return
		}
		u.failed = true
		return
	}
	ts := tailscale{e: u.e, path: path}
	off := ts.offCmd()
	if u.o.dryRun {
		u.note("tunnel: run %s if %s%s still proxies to %s", describe(off), hostPort(t.Host), WebhookPath, t.Target)
		u.st.Tunnel = TunnelState{}
		return
	}
	st, err := ts.status(ctx)
	if err != nil {
		u.note("tunnel: cannot check the Funnel: %v", err)
		u.failed = true
		return
	}
	cfg, err := ts.serveStatus(ctx)
	if err != nil {
		u.note("tunnel: cannot check the Funnel: %v", err)
		u.failed = true
		return
	}
	got := cfg.proxy(t.Host)
	switch {
	case st.dnsName() != t.Host:
		// The Funnel may still be up under the old name, so the record
		// stays for a later uninstall --tunnel.
		u.note("tunnel: this node is now %s, not %s; left its serve config and kept the record. If the Funnel is still there, remove it with: %s", st.dnsName(), t.Host, offCommand())
		return
	case got == "":
		u.note("tunnel: the Funnel on %s is already gone", displayURL(funnelURL(t.Host)))
	case got != t.Target:
		u.note("tunnel: %s%s now proxies to %s, not %s; left it", hostPort(t.Host), WebhookPath, got, t.Target)
	default:
		res, err := u.e.run(ctx, off)
		if err != nil || res.ExitCode != 0 {
			u.note("tunnel: cannot remove the Funnel: %v", toolError(off, res, err))
			u.failed = true
			return
		}
		// off can exit 0 and leave the handler, so read it back.
		cfg, err := ts.serveStatus(ctx)
		if err != nil {
			u.note("tunnel: cannot check the Funnel was removed: %v", err)
			u.failed = true
			return
		}
		if cfg.proxy(t.Host) != "" {
			u.note("tunnel: %s exited 0, but %s%s still has a handler; the record stays", filepath.Base(off.Path), hostPort(t.Host), WebhookPath)
			u.failed = true
			return
		}
		u.note("tunnel: removed the Funnel on %s; other serve handlers were left", displayURL(funnelURL(t.Host)))
	}
	u.st.Tunnel = TunnelState{}
}

// ---- doctor -----------------------------------------------------------

// funnelMissing is D8's warning and fix for a recorded Funnel whose
// /webhook handler is gone, no longer public, or proxies to another port
// than the service's, or "". It reads tailscale serve status --json only.
func (d *doctor) funnelMissing(ctx context.Context) (why, fix string) {
	t := d.st.Tunnel
	if t.Kind != TunnelTailscale {
		return "", ""
	}
	fix = "run gh-run-tap setup --start-tunnel tailscale"
	path, err := tailscalePath(d.e)
	if err != nil {
		return "the Funnel recorded cannot be checked: " + err.Error(), fix
	}
	cfg, err := tailscale{e: d.e, path: path}.serveStatus(ctx)
	if err != nil {
		return "the Funnel recorded cannot be checked: " + err.Error(), fix
	}
	// Without a service record the port is unknown; the recorded target
	// stands in for it.
	want := t.Target
	if sv := d.st.Service; sv != nil && sv.Port != 0 {
		want = funnelTarget(sv.Port)
		if want != t.Target && cfg.serves(t.Host, t.Target) {
			why = fmt.Sprintf("the Funnel on %s%s proxies to %s, but the daemon listens on port %d", hostPort(t.Host), WebhookPath, t.Target, sv.Port)
			if !carriesURL(t, d.st.PublicURL) {
				// Moving it would replace the saved public URL.
				return why + ", and it no longer carries the public URL", "run " + removeCommand(t)
			}
			if !t.StartedBySetup {
				return why, "run " + enableCommand(want)
			}
			return why, "run " + moveCommand(sv.Port) + ", or gh-run-tap uninstall --tunnel to remove it"
		}
	}
	if !cfg.serves(t.Host, want) {
		return fmt.Sprintf("the Funnel recorded no longer serves %s%s to %s, so GitHub cannot reach the daemon", hostPort(t.Host), WebhookPath, want), fix
	}
	return "", ""
}
