package onboard

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"regexp"
	"strings"
)

// Public URL rules (slice 3 spec section 4.5).
const (
	// MaxPublicURL is the longest public URL setup takes.
	MaxPublicURL = 2048
	// WebhookPath is the receiver's one path.
	WebhookPath = "/webhook"
	smeeHost    = "smee.io"
	trialDomain = "trycloudflare.com"
	// smeeRedacted is how every output shows a smee URL: the channel is a
	// credential.
	smeeRedacted = "https://smee.io/<redacted>"
)

// publicPorts are the ports a public URL may name: the three Funnel offers.
var publicPorts = map[string]bool{"443": true, "8443": true, "10000": true}

var (
	dnsName     = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?(\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)+$`)
	smeeChannel = regexp.MustCompile(`^/[A-Za-z0-9_-]{1,128}$`)
)

// parsePublicURL checks raw against the rules of section 4.5 and returns
// it in canonical form: lower-case host, no default port.
func parsePublicURL(raw string) (string, error) {
	switch {
	case raw == "":
		return "", errors.New("the public URL is empty")
	case len(raw) > MaxPublicURL:
		return "", fmt.Errorf("the public URL is %d characters; at most %d", len(raw), MaxPublicURL)
	case strings.IndexFunc(raw, func(r rune) bool { return r <= ' ' || r == 0x7f }) >= 0:
		return "", errors.New("the public URL holds a space or control character")
	case strings.ContainsAny(raw, "?#"):
		return "", errors.New("the public URL may not have a query or fragment")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", errors.New("the public URL does not parse")
	}
	if u.Scheme != "https" {
		return "", errors.New("the public URL must start with https://")
	}
	if u.Opaque != "" || u.Host == "" {
		return "", errors.New("the public URL has no host")
	}
	if u.User != nil {
		return "", errors.New("the public URL may not hold a user name or password")
	}
	host := strings.ToLower(u.Hostname())
	switch {
	case net.ParseIP(host) != nil || strings.HasPrefix(u.Host, "["):
		return "", errors.New("the public URL's host must be a DNS name, not an IP address")
	case host == "localhost" || strings.HasSuffix(host, ".localhost"):
		return "", errors.New("the public URL's host may not be localhost")
	case !dnsName.MatchString(host) || len(host) > 253:
		return "", fmt.Errorf("the public URL's host %q is not a DNS name", host)
	}
	port := u.Port()
	if strings.HasSuffix(u.Host, ":") || (port != "" && !publicPorts[port]) {
		return "", errors.New("the public URL's port must be absent or one of 443, 8443, 10000")
	}
	path := u.EscapedPath()
	if host == smeeHost {
		if port != "" {
			return "", errors.New("a smee.io URL may not name a port")
		}
		if !smeeChannel.MatchString(path) {
			return "", errors.New("a smee.io URL must be https://smee.io/<channel>")
		}
	} else if path != WebhookPath {
		return "", fmt.Errorf("the public URL's path must be %s", WebhookPath)
	}
	hp := host
	if port != "" && port != "443" {
		hp = net.JoinHostPort(host, port)
	}
	return "https://" + hp + path, nil
}

// publicHostPort is canon's host with its port, if it names one: the Host
// header a client sends, so the --allow-host value.
func publicHostPort(canon string) string {
	u, err := url.Parse(canon)
	if err != nil {
		return ""
	}
	return u.Host
}

// publicHostname is canon's host without a port, lower-cased: what the
// smee and trial checks compare, so a port cannot slip past them.
func publicHostname(canon string) string {
	u, err := url.Parse(canon)
	if err != nil {
		return ""
	}
	return strings.ToLower(u.Hostname())
}

func isSmee(canon string) bool { return publicHostname(canon) == smeeHost }

// isTrial reports whether canon is a trial URL: a quick cloudflared tunnel
// or a smee channel. Either needs --allow-trial-url or a second typed
// confirmation before a hook points at it.
func isTrial(canon string) bool {
	h := publicHostname(canon)
	return h == smeeHost || h == trialDomain || strings.HasSuffix(h, "."+trialDomain)
}

// displayURL is how output shows a public URL: a smee channel is redacted.
func displayURL(canon string) string {
	if isSmee(canon) {
		return smeeRedacted
	}
	return canon
}

// redactURL replaces a smee URL inside text that came from elsewhere, such
// as a GitHub error message.
func redactURL(text, canon string) string {
	if canon == "" || !isSmee(canon) {
		return text
	}
	text = strings.ReplaceAll(text, canon, smeeRedacted)
	return strings.ReplaceAll(text, strings.TrimPrefix(canon, "https://"), "smee.io/<redacted>")
}

// allowHostFor is the --allow-host a public URL needs, or "" for smee: the
// smee client posts to 127.0.0.1, which the daemon allows by default.
func allowHostFor(canon string) string {
	if canon == "" || isSmee(canon) {
		return ""
	}
	return publicHostPort(canon)
}

// sameURL compares two hook URLs after canonical form, so a hook made by
// hand with an upper-case host or an explicit :443 still matches.
func sameURL(a, b string) bool {
	if a == b {
		return true
	}
	ca, err := parsePublicURL(a)
	if err != nil {
		return false
	}
	cb, err := parsePublicURL(b)
	return err == nil && ca == cb
}

// replaceAllowHost returns hosts with old's host swapped for new's, so a
// changed public URL does not leave the previous tunnel allowed.
func replaceAllowHost(hosts []string, old, new string) ([]string, error) {
	oh, nh := allowHostFor(old), allowHostFor(new)
	out := make([]string, 0, len(hosts)+1)
	for _, h := range hosts {
		if oh != "" && strings.EqualFold(h, oh) {
			continue
		}
		out = append(out, h)
	}
	if nh != "" {
		found := false
		for _, h := range out {
			found = found || strings.EqualFold(h, nh)
		}
		if !found {
			out = append(out, nh)
		}
	}
	if len(out) > MaxAllowHosts {
		return hosts, fmt.Errorf("the unit would carry %d allow-hosts (%s); at most %d", len(out), strings.Join(out, ", "), MaxAllowHosts)
	}
	return out, nil
}

// tunnelGuide prints the commands of section 4.5 for each tunnel tool on
// PATH. setup itself starts only a Tailscale Funnel, with --start-tunnel.
func tunnelGuide(e *Env, w io.Writer, port int) {
	type tool struct{ name, cmds string }
	p := fmt.Sprint(port)
	tools := []tool{
		{"cloudflared", "  named tunnel (stable host):\n" +
			"    cloudflared tunnel login\n" +
			"    cloudflared tunnel create <name>\n" +
			"    cloudflared tunnel route dns <name> <host>\n" +
			"    cloudflared tunnel run <name>\n" +
			"    public URL: https://<host>/webhook; point the tunnel's ingress at http://localhost:" + p + "\n" +
			"  quick tunnel (new host on every run, a trial URL):\n" +
			"    cloudflared tunnel --url http://localhost:" + p + "\n" +
			"    public URL: https://<random>.trycloudflare.com/webhook\n"},
		{"tailscale", "  Funnel on port 443, /webhook only:\n" +
			"    gh-run-tap setup --start-tunnel tailscale\n" +
			"    or: tailscale funnel --bg --https=443 --set-path=/webhook http://127.0.0.1:" + p + "/webhook\n" +
			"    public URL: https://<machine>.<tailnet>.ts.net/webhook\n"},
		{"smee", "  smee channel (a trial URL; the channel URL is a credential):\n" +
			"    smee --url <channel URL> --target http://127.0.0.1:" + p + "/webhook\n" +
			"    public URL: the channel URL\n"},
	}
	var missing []string
	found := false
	for _, t := range tools {
		if _, err := e.LookPath(t.name); err != nil {
			missing = append(missing, t.name)
			continue
		}
		if !found {
			fmt.Fprintln(w, "GitHub needs a public HTTPS URL that reaches the daemon. setup starts only a Tailscale Funnel, and only with --start-tunnel tailscale; otherwise run one of these yourself:")
			found = true
		}
		fmt.Fprintf(w, "%s:\n%s", t.name, t.cmds)
	}
	if !found {
		fmt.Fprintln(w, "GitHub needs a public HTTPS URL that reaches the daemon, and none of cloudflared, tailscale or smee is on PATH. Install one and run setup again, or enter a URL you already have.")
		return
	}
	if len(missing) > 0 {
		fmt.Fprintf(w, "not on PATH: %s\n", strings.Join(missing, ", "))
	}
}
