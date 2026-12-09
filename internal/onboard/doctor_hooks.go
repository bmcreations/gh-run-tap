package onboard

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
)

// D8: the saved public URL's host is among the unit's --allow-host values.
func (d *doctor) publicURL() Check {
	c := Check{ID: "D8", Name: "public URL"}
	u := d.st.PublicURL
	if u == "" {
		c.Status, c.Detail = StatusWarn, "no public URL saved; GitHub cannot reach the daemon"
		c.Fix = "start a tunnel and run gh-run-tap setup --public-url https://<host>/webhook"
		return c
	}
	if _, err := parsePublicURL(u); err != nil {
		c.Status, c.Detail = StatusFail, "the saved public URL is not valid: "+err.Error()
		c.Fix = "run gh-run-tap setup --public-url https://<host>/webhook"
		return c
	}
	host := allowHostFor(u)
	if host == "" {
		c.Status, c.Detail = StatusOK, displayURL(u)+"; the smee client posts to the loopback address the daemon allows by default"
		return c
	}
	if d.mgr == nil {
		c.Status, c.Detail = StatusWarn, displayURL(u)+"; no service manager to compare with"
		return c
	}
	b, err := os.ReadFile(d.mgr.path)
	if errors.Is(err, os.ErrNotExist) {
		c.Status, c.Detail = StatusWarn, fmt.Sprintf("%s; no unit at %s, so serve's own --allow-host is unknown", u, d.mgr.path)
		c.Fix = "pass --allow-host " + host + " to gh-run-tap serve, or run gh-run-tap setup"
		return c
	}
	if err != nil {
		c.Status, c.Detail = StatusWarn, err.Error()
		return c
	}
	args, err := unitArgs(d.mgr.kind, b)
	if err != nil {
		c.Status, c.Detail = StatusWarn, fmt.Sprintf("%s: %v", d.mgr.path, err)
		return c
	}
	for i := 0; i+1 < len(args); i++ {
		if args[i] == "--allow-host" && strings.EqualFold(args[i+1], host) {
			c.Status, c.Detail = StatusOK, fmt.Sprintf("%s; the unit allows Host %s", u, host)
			return c
		}
	}
	c.Status = StatusFail
	c.Detail = fmt.Sprintf("%s; the unit at %s does not allow Host %s, so the daemon rejects every delivery", u, d.mgr.path, host)
	c.Fix = "run gh-run-tap setup to re-render the unit"
	return c
}

// D10, with --remote only: each recorded hook exists, is active, includes
// workflow_run and posts to the saved URL. The only gh calls are GETs.
func (d *doctor) hooks(ctx context.Context) Check {
	c := Check{ID: "D10", Name: "hooks"}
	if len(d.st.Hooks) == 0 {
		c.Status, c.Detail = StatusOK, "no hooks recorded"
		return c
	}
	path, err := ghPath(d.e)
	if err != nil {
		c.Status, c.Detail = StatusWarn, err.Error()
		return c
	}
	g := gh{e: d.e, path: path}
	c.Status = StatusOK
	var parts []string
	worse := func(s string) {
		if s == StatusFail || (s == StatusWarn && c.Status == StatusOK) {
			c.Status = s
		}
	}
	for _, h := range d.st.Hooks {
		if ctx.Err() != nil {
			worse(StatusWarn)
			parts = append(parts, "interrupted")
			break
		}
		t := target{scope: h.Scope, name: h.Target}
		name := fmt.Sprintf("%s hook %d", t, h.ID)
		if (h.Scope != scopeRepo && h.Scope != scopeOrg) || !validTarget(t) || h.ID <= 0 {
			worse(StatusFail)
			parts = append(parts, fmt.Sprintf("record %q/%d is not a valid hook", h.Target, h.ID))
			continue
		}
		problem, status := d.checkHook(ctx, g, t, h.ID)
		worse(status)
		if status == StatusOK {
			parts = append(parts, name+" ok")
		} else {
			parts = append(parts, name+": "+problem)
		}
	}
	c.Detail = strings.Join(parts, "; ")
	if c.Status == StatusFail {
		c.Fix = "run gh-run-tap setup --repo or --org for that target to create a new hook"
	}
	return c
}

func (d *doctor) checkHook(ctx context.Context, g gh, t target, id int64) (string, string) {
	r, err := g.call(ctx, "GET", hookPath(t, id), nil)
	if err != nil {
		return err.Error(), StatusWarn
	}
	if r.status == 404 {
		return "gone, or the gh token cannot read it", StatusFail
	}
	if !r.ok() {
		return fmt.Sprintf("HTTP %d: %s", r.status, r.message(d.st.PublicURL)), StatusWarn
	}
	var h hook
	if json.Unmarshal(r.body, &h) != nil {
		return "the reply is not a hook", StatusWarn
	}
	var bad []string
	if !h.Active {
		bad = append(bad, "inactive")
	}
	if !h.workflowRun() {
		bad = append(bad, "does not include workflow_run")
	}
	if d.st.PublicURL == "" || !sameURL(h.Config.URL, d.st.PublicURL) {
		bad = append(bad, "posts to another URL than the saved one")
	}
	if len(bad) > 0 {
		return strings.Join(bad, ", "), StatusFail
	}
	return "", StatusOK
}
