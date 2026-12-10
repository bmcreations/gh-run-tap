package onboard

import (
	"fmt"
	"strings"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/reconcile"
)

// RecoveredWarn is how many transitions polling may find since the last
// delivery before D11 says webhooks are not arriving (slice 4 spec
// section 6). One can be a delivery GitHub is still retrying.
const RecoveredWarn = 2

// D11: what the daemon's reconciler reports. It never fails: webhooks
// still work without reconciliation.
func (d *doctor) reconcile(st *hub.Status) Check {
	c := Check{ID: "D11", Name: "reconcile", Status: StatusWarn}
	if st == nil {
		c.Detail = "the daemon did not answer, so the reconcile state is unknown"
		return c
	}
	r := st.Reconcile
	if r == nil {
		c.Detail, c.Fix = "the daemon reports no reconciler; it started before this version", "restart the daemon"
		return c
	}
	now := d.e.Now()
	var parts []string
	switch r.State {
	case reconcile.StateOK:
		c.Status = StatusOK
		p := "polling while agents are subscribed"
		if r.LastOKAt != nil {
			p += "; last answer " + age(now, *r.LastOKAt) + " ago"
		}
		parts = append(parts, p, fmt.Sprintf("%d calls, %d not modified, %d recovered since start", r.Calls, r.NotModified, r.Recovered))
	case reconcile.StateIdle:
		c.Status = StatusOK
		parts = append(parts, "idle: no agent is subscribed, so nothing is polled")
	case reconcile.StateOff:
		c.Fix = "run gh-run-tap setup"
		parts = append(parts, "off: the daemon runs without --gh, so a transition whose webhook never arrives is not found")
	case reconcile.StateNoGH:
		c.Fix = "install the GitHub CLI, then run gh-run-tap setup"
		parts = append(parts, "the gh path the daemon was started with is missing or not executable")
	case reconcile.StateAuth:
		c.Fix = "gh auth status"
		parts = append(parts, "gh is not signed in to github.com; the daemon checks again every "+reconcile.AuthRecheck.String())
	case reconcile.StateRateLimited:
		parts = append(parts, "GitHub's rate limit for gh is used up"+resumes(r.PausedUntil))
	case reconcile.StateBackoff:
		c.Fix = "read the log at " + d.e.logPath()
		parts = append(parts, "gh calls are failing"+resumes(r.PausedUntil))
	case reconcile.StateTimeout:
		c.Fix = "run gh auth status in a terminal; if it waits for the keyring, unlock it"
		parts = append(parts, fmt.Sprintf("gh calls are not answering within %v; a gh blocked on a locked keyring looks like this", reconcile.CallTimeout))
	default:
		parts = append(parts, "unknown state "+r.State)
	}
	if r.LastError != nil && c.Status == StatusWarn {
		parts = append(parts, "last error: "+*r.LastError)
	}
	if r.RecoveredSinceDelivery >= RecoveredWarn {
		c.Status = StatusWarn
		if st.LastDeliveryAt != nil {
			parts = append(parts, fmt.Sprintf("webhooks are not arriving: %d transitions were found by polling since the last delivery at %s", r.RecoveredSinceDelivery, stamp(*st.LastDeliveryAt)))
		} else {
			parts = append(parts, fmt.Sprintf("webhooks are not arriving: %d transitions were found by polling and no delivery has arrived since the daemon started at %s", r.RecoveredSinceDelivery, stamp(st.StartedAt)))
		}
		if c.Fix == "" {
			c.Fix = "run gh-run-tap doctor --remote to check the webhooks"
		}
	}
	c.Detail = strings.Join(parts, "; ")
	return c
}

// resumes says when a pause ends, if the reconciler reported one.
func resumes(until *time.Time) string {
	if until == nil {
		return ""
	}
	return "; polling resumes at " + stamp(*until)
}

// stamp formats a time in D11 text: UTC, to the second.
func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339) }
