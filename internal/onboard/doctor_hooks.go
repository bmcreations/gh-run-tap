package onboard

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
)

// D8: the saved public URL's host is among the unit's --allow-host values,
// and a Funnel setup recorded still serves /webhook.
func (d *doctor) publicURL(ctx context.Context) Check {
	c := d.publicURLHost()
	if c.Status != StatusOK {
		return c
	}
	if why := d.funnelMissing(ctx); why != "" {
		c.Status, c.Detail = StatusWarn, c.Detail+"; "+why
		c.Fix = "run gh-run-tap setup --start-tunnel tailscale"
	}
	return c
}

func (d *doctor) publicURLHost() Check {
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
		c.Status, c.Detail = StatusWarn, fmt.Sprintf("%s; no unit at %s, so serve's own --allow-host is unknown", displayURL(u), d.mgr.path)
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
			c.Status, c.Detail = StatusOK, fmt.Sprintf("%s; the unit allows Host %s", displayURL(u), host)
			return c
		}
	}
	c.Status = StatusFail
	c.Detail = fmt.Sprintf("%s; the unit at %s does not allow Host %s, so the daemon rejects every delivery", displayURL(u), d.mgr.path, host)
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
	var parts, fixes []string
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
		problem, status, fix := d.checkHook(ctx, g, t, h)
		worse(status)
		if status == StatusOK {
			parts = append(parts, name+" ok")
		} else {
			parts = append(parts, name+": "+problem)
		}
		if fix != "" {
			fixes = append(fixes, fix)
		}
	}
	c.Detail = strings.Join(parts, "; ")
	if c.Status == StatusFail {
		c.Fix = strings.Join(fixes, "; ")
	}
	return c
}

// setupFlag is the setup flag that names t.
func setupFlag(t target) string {
	if t.scope == scopeOrg {
		return "--org " + t.name
	}
	return "--repo " + t.name
}

// checkHook reads one recorded hook and returns what is wrong with it, the
// status, and for a fail the fix.
func (d *doctor) checkHook(ctx context.Context, g gh, t target, rec HookState) (problem, status, fix string) {
	r, err := g.call(ctx, "GET", hookPath(t, rec.ID), nil)
	if err != nil {
		return err.Error(), StatusWarn, ""
	}
	if r.status == 404 {
		return "gone, or the gh token cannot read it", StatusFail,
			fmt.Sprintf("if hook %d is gone, run gh-run-tap setup %s, which drops its record and creates a new hook; otherwise give the gh token the Webhooks permission on %s", rec.ID, setupFlag(t), t)
	}
	if !r.ok() {
		return fmt.Sprintf("HTTP %d: %s", r.status, r.message(d.st.PublicURL)), StatusWarn, ""
	}
	var h hook
	if json.Unmarshal(r.body, &h) != nil {
		return "the reply is not a hook", StatusWarn, ""
	}
	var bad []string
	if !h.Active {
		bad = append(bad, "inactive")
	}
	if h.Config.ContentType != "json" {
		bad = append(bad, "does not send JSON")
	}
	if !h.workflowRun() {
		bad = append(bad, "does not include workflow_run")
	}
	if d.st.PublicURL == "" || !sameURL(h.Config.URL, d.st.PublicURL) {
		bad = append(bad, "posts to another URL than the saved one")
	}
	if len(bad) == 0 {
		return "", StatusOK, ""
	}
	// An adopted record: setup drops it and creates or adopts a hook that
	// matches. GitHub refuses a new hook on a URL an inactive hook holds,
	// so an inactive one needs reactivating or deleting first.
	fix = fmt.Sprintf("run gh-run-tap setup %s, which drops the record of hook %d (setup did not create it, so it stays on GitHub) and creates or adopts a hook that matches", setupFlag(t), rec.ID)
	if h.onlyInactive(d.st.PublicURL) {
		fix = fmt.Sprintf("reactivate hook %d with %s, or delete it with %s; then run gh-run-tap setup %s",
			rec.ID, reactivateHint(t, rec.ID), deleteHint(t, rec.ID), setupFlag(t))
	}
	if rec.Created {
		fix = fmt.Sprintf("delete hook %d with %s, then run gh-run-tap setup %s", rec.ID, deleteHint(t, rec.ID), setupFlag(t))
	}
	return strings.Join(bad, ", "), StatusFail, fix
}
