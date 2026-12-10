package onboard

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/hub"
)

// ---- S3: public URL ---------------------------------------------------

// publicURLStep records the public URL and swaps its host into the unit's
// allow-hosts, so S4 re-renders the unit and restarts the daemon. A URL
// equal to the saved one changes nothing.
func (s *setupRun) publicURLStep(ctx context.Context) int {
	saved := s.st.PublicURL
	want := s.o.publicURL
	if want == "" && s.interactive() {
		want = s.askPublicURL(saved)
		if ctx.Err() != nil {
			return s.stopped(ctx)
		}
	}
	if want == "" {
		want = saved
	}
	if want == "" {
		s.note("public URL: not set; webhooks need one (gh-run-tap setup --public-url https://<host>/webhook)")
		return ExitOK
	}
	hosts, err := replaceAllowHost(s.st.AllowHosts, saved, want)
	if err != nil {
		s.e.logf("gh-run-tap setup: %v", err)
		s.printSummary()
		return ExitUsage
	}
	if want == saved && strings.Join(hosts, "\n") == strings.Join(s.st.AllowHosts, "\n") {
		s.note("public URL: %s (saved)", displayURL(want))
		return ExitOK
	}
	s.urlChanged = want != saved
	s.st.PublicURL, s.st.AllowHosts = want, hosts
	if s.o.dryRun {
		s.plan("public URL: would record %s in %s", displayURL(want), s.e.statePath())
		return ExitOK
	}
	if err := s.saveState(); err != nil {
		return s.fail("%v", err)
	}
	if h := allowHostFor(want); h != "" {
		s.note("public URL: %s recorded; the unit allows Host %s", displayURL(want), h)
	} else {
		s.note("public URL: %s recorded; the smee client posts to the loopback address the daemon already allows", displayURL(want))
	}
	return ExitOK
}

// askPublicURL prints tunnel guidance and asks for the URL. Empty keeps
// the saved one, or means "later" when there is none. An invalid answer is
// asked again, Attempts times in all.
func (s *setupRun) askPublicURL(saved string) string {
	q := "Public webhook URL (empty for later):"
	if saved != "" {
		q = fmt.Sprintf("Public webhook URL (empty keeps %s):", displayURL(saved))
	} else {
		tunnelGuide(s.e, s.e.Stderr, s.o.port)
	}
	for i := 0; i < Attempts; i++ {
		line, ok := s.ask.line(q)
		if !ok || line == "" {
			return ""
		}
		u, err := parsePublicURL(line)
		if err == nil {
			return u
		}
		fmt.Fprintln(s.e.Stderr, err)
	}
	return ""
}

// restartWarning is what the S4 prompt adds when the public URL changed.
func (s *setupRun) restartWarning() string {
	if !s.urlChanged {
		return ""
	}
	return " The public URL changed, so the daemon restarts with the new allow-host; a restart empties its dedupe set and state cache."
}

// checkTargets refuses, before any step runs, a --non-interactive run that
// names targets the step could not serve: no public URL, or a trial URL
// without --allow-trial-url, which would need a second typed confirmation.
func (s *setupRun) checkTargets() int {
	if len(s.o.targets) == 0 || !s.o.nonInteractive || s.o.dryRun {
		return -1
	}
	u := s.o.publicURL
	if u == "" && s.o.startTunnel != "" {
		// The Funnel's URL, read in S1, is never a trial URL.
		return -1
	}
	if u == "" {
		u = s.st.PublicURL
	}
	if u == "" {
		return usageError(s.e.Stderr, "setup", "--repo and --org need a public URL; pass --public-url")
	}
	if isTrial(u) && !s.o.allowTrial {
		return usageError(s.e.Stderr, "setup", "%s is a trial URL; pass --allow-trial-url to register a webhook against it", displayURL(u))
	}
	return -1
}

// ---- S6 and S7: webhooks ----------------------------------------------

// hooksStep creates or adopts a hook per target and verifies each with a
// ping. A failed target is reported and the others continue; any failure
// makes setup exit 1 after doctor.
func (s *setupRun) hooksStep(ctx context.Context) int {
	targets := s.o.targets
	named := len(targets) > 0
	if !named && !s.interactive() {
		return ExitOK
	}
	url := s.st.PublicURL
	if url == "" {
		if named {
			s.hookFail("webhooks: not created: no public URL; pass --public-url")
		} else {
			s.note("webhooks: skipped; no public URL")
		}
		return ExitOK
	}
	if !named {
		targets = s.askTargets(url)
		if ctx.Err() != nil {
			return s.stopped(ctx)
		}
		if len(targets) == 0 {
			s.note("webhooks: none created")
			return ExitOK
		}
	}
	if isTrial(url) && !s.o.allowTrial {
		switch {
		case s.o.dryRun:
			s.plan("webhooks: %s is a trial URL; setup would ask for a second confirmation", displayURL(url))
		case s.interactive():
			q := fmt.Sprintf("%s is a trial URL: its host changes or anyone holding it can read deliveries. Register webhooks against it anyway?", displayURL(url))
			yes := s.ask.ask(q, false)
			if ctx.Err() != nil {
				return s.stopped(ctx)
			}
			if !yes {
				s.note("webhooks: skipped; trial URL not confirmed")
				return ExitOK
			}
		}
	}

	path, err := ghPath(s.e)
	if err != nil {
		if s.o.dryRun {
			s.plan("webhooks: %v", err)
			return ExitOK
		}
		s.hookFail("webhooks: not created: %v", err)
		return ExitOK
	}
	g := gh{e: s.e, path: path}
	pctx, cancel := context.WithTimeout(ctx, ProbeTimeout)
	_, perr := s.e.Probe(pctx, s.socket())
	cancel()
	var secret string
	if s.o.dryRun {
		if perr != nil {
			s.plan("webhooks: the daemon does not answer on %s yet; setup needs it to before it creates a hook", s.socket())
		}
	} else {
		if perr != nil {
			s.hookFail("webhooks: not created: the daemon does not answer on %s", s.socket())
			return ExitOK
		}
		if err := g.authOK(ctx); err != nil {
			s.hookFail("webhooks: not created: %v", err)
			return ExitOK
		}
		if secret, err = s.e.storedSecret(); err != nil {
			s.hookFail("webhooks: not created: reading the secret: %v", err)
			return ExitOK
		}
	}
	for _, t := range targets {
		if ctx.Err() != nil {
			break
		}
		if code := s.hookTarget(ctx, g, t, url, secret); code != ExitOK {
			return code
		}
	}
	return ExitOK
}

func (s *setupRun) hookFail(format string, a ...any) {
	s.hooksFailed = true
	s.note(format, a...)
}

// askTargets reads repositories and organizations until an empty line, and
// confirms each one (default No). A cancelled prompt ends the list; the
// caller checks ctx.Err().
func (s *setupRun) askTargets(url string) []target {
	var out []target
	bad := 0
	for len(out) < MaxTargets && bad < Attempts {
		line, ok := s.ask.line("Create a webhook on a repository (owner/name) or organization (name)? Empty to finish:")
		if !ok || line == "" {
			break
		}
		t, valid := parseTarget(line)
		if !valid {
			bad++
			fmt.Fprintln(s.e.Stderr, "not a repository (owner/name) or organization name")
			continue
		}
		yes := s.ask.ask(fmt.Sprintf("Create a webhook on %s that posts workflow_run events to %s?", t, displayURL(url)), false)
		if s.ask.ctx.Err() != nil {
			return nil
		}
		if yes {
			out = append(out, t)
		}
	}
	return out
}

// hookTarget runs S6 and S7 for one target. It returns non-zero only for
// a signal, after rolling back a hook this run created.
func (s *setupRun) hookTarget(ctx context.Context, g gh, t target, url, secret string) int {
	hs, err := g.listHooks(ctx, t, url)
	// gh calls run to completion after a signal, so stop here rather than
	// create a hook only to roll it back.
	if ctx.Err() != nil {
		return s.stopped(ctx)
	}
	if err != nil {
		s.hookFail("webhooks: %s failed: %v", t, err)
		return ExitOK
	}
	s.pruneHooks(g, t, url, hs)
	adopt, others, unusable := classify(hs, url)
	if len(others) > 0 {
		s.note("webhooks: %s: hooks %s also post to this URL; left alone", t, joinIDs(others))
	}
	if len(unusable) > 0 {
		s.note("webhooks: %s: hooks %s post workflow_run to this URL but are inactive or do not send JSON; left alone, and setup does not adopt them", t, joinIDs(unusable))
	}
	if s.o.dryRun {
		s.hookPlan(g, t, url, adopt)
		return ExitOK
	}
	id, created := adopt, false
	if adopt == 0 {
		if id, err = g.createHook(ctx, t, url, secret); err != nil {
			var refused refusedError
			if errors.As(err, &refused) {
				// Recorded so D10 fails on it: a refusal leaves no hook
				// recorded, the same as a run that never got this far.
				if s.recordRefusal(t) {
					if serr := s.saveState(); serr != nil {
						s.e.logf("gh-run-tap setup: %v", serr)
					}
				}
				if hint := refusedHint(t, url, hs); hint != "" {
					s.hookFail("webhooks: %s failed: %v; %s", t, err, hint)
					return ExitOK
				}
			}
			s.hookFail("webhooks: %s failed: %v", t, err)
			return ExitOK
		}
		created = true
		s.recordHook(t, id, true)
		if err := s.saveState(); err != nil {
			// Unrecorded, uninstall --hooks would never find it.
			s.dropHook(t, id)
			if derr := g.deleteHook(context.Background(), t, id, url); derr != nil && !errors.Is(derr, errHookNotFound) {
				s.hookFail("webhooks: %s failed: recording hook %d: %v; deleting it failed too (%v), so it is on GitHub and not recorded: delete it with %s", t, id, err, derr, deleteHint(t, id))
				return ExitOK
			}
			s.hookFail("webhooks: %s failed: recording hook %d: %v; deleted it", t, id, err)
			return ExitOK
		}
	}
	ok, why, err := s.verify(ctx, g, t, id)
	if err != nil {
		// A signal during the wait: roll back what this run created.
		if created {
			s.note("webhooks: %s: interrupted while waiting for the ping of hook %d; %s", t, id, s.rollbackHook(g, t, id, url))
		}
		s.printSummary()
		return interrupted(ctx)
	}
	verb := "adopted"
	if created {
		verb = "created"
	}
	if ok {
		// A verified hook clears a refusal from an earlier run, including
		// when the hook is one this setup already records: a hook it
		// created keeps its record while inactive, so reactivating it adds
		// no record here.
		changed := s.dropRefusal(t)
		if !created && !s.hasHook(t, id) {
			s.recordHook(t, id, false)
			changed = true
		}
		if changed {
			if err := s.saveState(); err != nil {
				s.e.logf("gh-run-tap setup: %v", err)
			}
		}
		s.note("webhooks: %s: hook %d %s and verified by a ping", t, id, verb)
		return ExitOK
	}
	if created {
		s.hookFail("webhooks: %s failed: hook %d did not deliver its ping (%s); %s", t, id, why, s.rollbackHook(g, t, id, url))
		return ExitOK
	}
	s.hookFail("webhooks: %s failed: hook %d (adopted) did not deliver its ping (%s); setup did not create it, so it is left alone", t, id, why)
	return ExitOK
}

// rollbackHook deletes a hook this run created and drops it from the state
// file. A failed delete keeps the record, so uninstall --hooks can retry.
func (s *setupRun) rollbackHook(g gh, t target, id int64, url string) string {
	// A 404 here means gone: this run created the hook, so the token could
	// manage it moments ago.
	if err := g.deleteHook(context.Background(), t, id, url); err != nil && !errors.Is(err, errHookNotFound) {
		return fmt.Sprintf("deleting it failed (%v); it stays recorded for gh-run-tap uninstall --hooks", err)
	}
	s.dropHook(t, id)
	if err := s.saveState(); err != nil {
		s.e.logf("gh-run-tap setup: %v", err)
	}
	return "deleted it"
}

// pruneHooks compares the records for t with its hook list. A record whose
// hook the list does not hold is dropped: the list read, so the hook is
// gone. A hook an earlier run adopted that is no longer adoptable at url
// (deactivated, or repointed) loses its record and stays on GitHub, since
// setup did not create it; the steps after this one then create or adopt
// a hook that matches. A hook an earlier run created that no longer posts
// to url is reported and left, since another tool may still use it; only
// its delete command is printed. A dry run reports the drops and writes
// nothing.
func (s *setupRun) pruneHooks(g gh, t target, url string, hs []hook) {
	listed := map[int64]hook{}
	for _, h := range hs {
		listed[h.ID] = h
	}
	var gone, stale []int64
	for _, r := range s.st.Hooks {
		if r.Scope != t.scope || !strings.EqualFold(r.Target, t.name) {
			continue
		}
		h, ok := listed[r.ID]
		switch {
		case !ok:
			gone = append(gone, r.ID)
		case !r.Created && !h.adoptable(url):
			stale = append(stale, r.ID)
			why := strings.Join(h.problems(url), ", ")
			if s.o.dryRun {
				s.plan("webhooks: %s: hook %d, which setup adopted, %s; would drop its record", t, r.ID, why)
				continue
			}
			s.note("webhooks: %s: hook %d, which setup adopted, %s; dropped its record and left the hook on GitHub", t, r.ID, why)
		case r.Created && !sameURL(h.Config.URL, url):
			s.note("webhooks: %s: hook %d, which setup created, posts to another URL than %s; left on GitHub. Delete it with %s",
				t, r.ID, displayURL(url), deleteHint(t, r.ID))
		}
	}
	if len(gone) == 0 && len(stale) == 0 {
		return
	}
	if s.o.dryRun {
		if len(gone) > 0 {
			s.plan("webhooks: %s: hooks %s are recorded but no longer on GitHub; would drop their records", t, joinIDs(gone))
		}
		return
	}
	for _, id := range append(gone, stale...) {
		s.dropHook(t, id)
	}
	if len(gone) > 0 {
		s.note("webhooks: %s: hooks %s are recorded but no longer on GitHub; dropped their records", t, joinIDs(gone))
	}
	if err := s.saveState(); err != nil {
		s.e.logf("gh-run-tap setup: %v", err)
	}
}

// hookPlan prints what S6 and S7 would do for t. The list GET above is the
// only gh call a dry run makes.
func (s *setupRun) hookPlan(g gh, t target, url string, adopt int64) {
	if adopt != 0 {
		s.plan("webhooks: %s: would adopt hook %d, which already posts workflow_run to %s", t, adopt, displayURL(url))
		s.plan("would run: %s", describe(g.cmd("POST", fmt.Sprintf("%s/pings", hookPath(t, adopt)), nil)))
		return
	}
	s.plan("webhooks: %s: would create a hook posting workflow_run to %s", t, displayURL(url))
	s.plan("would run: %s", planCmd(g.cmd("POST", t.api()+"/hooks", []byte{}), planBody(url)))
	s.plan("would run: %s", describe(g.cmd("POST", t.api()+"/hooks/<id>/pings", nil)))
	s.plan("if no ping arrives within %v, would run: %s", PingWait, describe(g.cmd("DELETE", t.api()+"/hooks/<id>", nil)))
}

// verify pings hook id and polls the daemon every PingPoll until its last
// ping is newer than the request and carries id. One PingWait deadline
// bounds the whole wait, probes included. ok false comes with a diagnosis
// from the rejection counters; err is set only when ctx ended.
func (s *setupRun) verify(ctx context.Context, g gh, t target, id int64) (ok bool, why string, err error) {
	if err := ctx.Err(); err != nil {
		return false, "", err
	}
	before := s.status(ctx, ProbeTimeout)
	if err := ctx.Err(); err != nil {
		return false, "", err
	}
	start := s.e.Now()
	r, cerr := g.call(ctx, "POST", hookPath(t, id)+"/pings", nil)
	if ctx.Err() != nil {
		return false, "", ctx.Err()
	}
	if cerr != nil {
		return false, "the ping request failed: " + cerr.Error(), nil
	}
	if !r.ok() {
		return false, fmt.Sprintf("the ping request got HTTP %d: %s", r.status, r.message(s.st.PublicURL)), nil
	}
	var last *hub.Status
	deadline := s.e.Now().Add(PingWait)
	for {
		left := deadline.Sub(s.e.Now())
		if left <= 0 {
			break
		}
		if err := s.e.Sleep(ctx, min(PingPoll, left)); err != nil {
			return false, "", err
		}
		if ctx.Err() != nil {
			return false, "", ctx.Err()
		}
		left = deadline.Sub(s.e.Now())
		if left <= 0 {
			break
		}
		if st := s.status(ctx, min(ProbeTimeout, left)); st != nil {
			last = st
			if pinged(st, id, start) {
				return true, "", nil
			}
		}
		if ctx.Err() != nil {
			return false, "", ctx.Err()
		}
	}
	return false, s.diagnose(before, last), nil
}

func (s *setupRun) status(ctx context.Context, timeout time.Duration) *hub.Status {
	pctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	st, err := s.e.Probe(pctx, s.socket())
	if err != nil {
		return nil
	}
	return st
}

func pinged(st *hub.Status, id int64, since time.Time) bool {
	return st.LastPingAt != nil && st.LastPingAt.After(since) &&
		st.LastPingHookID != nil && *st.LastPingHookID == id
}

// diagnose names the likely cause of a ping that never arrived, from the
// rejection counters before and after (section 4.6, step 5).
func (s *setupRun) diagnose(before, after *hub.Status) string {
	if after == nil {
		return "the daemon stopped answering during the wait"
	}
	rose := func(k string) bool {
		var b uint64
		if before != nil && before.StartedAt.Equal(after.StartedAt) {
			b = before.Rejections[k]
		}
		return after.Rejections[k] > b
	}
	var why []string
	if rose(hub.CountSignature) {
		why = append(why, "signature rejections rose: the hook holds a different secret from the daemon's")
	}
	if rose(hub.CountHost) {
		hosts := "only the loopback defaults"
		if len(s.st.AllowHosts) > 0 {
			hosts = strings.Join(s.st.AllowHosts, ", ")
		}
		why = append(why, fmt.Sprintf("host rejections rose: the tunnel's Host header is not allow-listed (the unit allows %s)", hosts))
	}
	if len(why) == 0 {
		return fmt.Sprintf("no rejection counter changed in %v: the tunnel is not delivering to the daemon", PingWait)
	}
	return strings.Join(why, "; ")
}

func joinIDs(ids []int64) string {
	s := make([]string, len(ids))
	for i, id := range ids {
		s[i] = fmt.Sprint(id)
	}
	return strings.Join(s, ", ")
}

// ---- state records ----------------------------------------------------

func sameHook(h HookState, t target, id int64) bool {
	return h.Scope == t.scope && strings.EqualFold(h.Target, t.name) && h.ID == id
}

func (s *setupRun) hasHook(t target, id int64) bool {
	for _, h := range s.st.Hooks {
		if sameHook(h, t, id) {
			return true
		}
	}
	return false
}

// recordHook adds or updates the record of hook id. A hook an earlier run
// created keeps created true when a later run adopts it. It drops a
// refusal recorded for t.
func (s *setupRun) recordHook(t target, id int64, created bool) {
	s.dropRefusal(t)
	for i, h := range s.st.Hooks {
		if sameHook(h, t, id) {
			s.st.Hooks[i].Created = h.Created || created
			return
		}
	}
	s.st.Hooks = append(s.st.Hooks, HookState{Scope: t.scope, Target: t.name, ID: id, Created: created})
}

func sameTarget(r HookRefusal, t target) bool {
	return r.Scope == t.scope && strings.EqualFold(r.Target, t.name)
}

// recordRefusal records GitHub's 422 for t and reports whether the state
// changed.
func (s *setupRun) recordRefusal(t target) bool {
	for _, r := range s.st.HookRefusals {
		if sameTarget(r, t) {
			return false
		}
	}
	s.st.HookRefusals = append(s.st.HookRefusals, HookRefusal{Scope: t.scope, Target: t.name})
	return true
}

// dropRefusal drops the refusal recorded for t and reports whether there
// was one.
func (s *setupRun) dropRefusal(t target) bool {
	out := s.st.HookRefusals[:0]
	for _, r := range s.st.HookRefusals {
		if !sameTarget(r, t) {
			out = append(out, r)
		}
	}
	dropped := len(out) < len(s.st.HookRefusals)
	s.st.HookRefusals = out
	return dropped
}

func (s *setupRun) dropHook(t target, id int64) {
	out := s.st.Hooks[:0]
	for _, h := range s.st.Hooks {
		if !sameHook(h, t, id) {
			out = append(out, h)
		}
	}
	s.st.Hooks = out
}
