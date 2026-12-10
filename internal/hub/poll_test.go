package hub_test

import (
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

// polled builds the event a poll returns for the fixture run, with the
// given status, attempt and updated_at, through event.FromRun.
func polled(t *testing.T, status string, attempt int, updated time.Time, mutate func(run map[string]any)) *event.Event {
	t.Helper()
	run := testkit.RESTRun(t, testkit.Fixture(t, "completed.payload.json"), func(r map[string]any) {
		r["status"] = status
		if status != "completed" {
			r["conclusion"] = nil
		}
		r["run_attempt"] = attempt
		r["updated_at"] = updated.UTC().Format(time.RFC3339)
		if mutate != nil {
			mutate(r)
		}
	})
	e, err := event.FromRun(testkit.Repo, run, nil)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func withID(id int64) func(map[string]any) {
	return func(r map[string]any) { r["id"] = id }
}

func shaSel(h *hub.Hub) *hub.Selector {
	for _, s := range h.PollSet().Selectors {
		if s.SHA != "" {
			return &s
		}
	}
	return nil
}

func rejections(h *hub.Hub) map[string]uint64 { return h.Status().Rejections }

func sameCounts(t *testing.T, name string, a, b map[string]uint64) {
	t.Helper()
	for k, v := range a {
		if b[k] != v {
			t.Errorf("%s: counter %s moved %d -> %d", name, k, v, b[k])
		}
	}
}

// B30, slice 4 spec section 4.4 row by row. Rows that do not ingest must
// leave the counters, the dedupe set and the dirty flag alone.
func TestApplyPolledTable(t *testing.T) {
	at := testkit.Now.Add(-5 * time.Minute)

	t.Run("lower cached, higher polled: recovered", func(t *testing.T) {
		h, _ := newHub()
		s := &sink{}
		subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA})
		h.Ingest(ev(t, testkit.Fixture(t, "requested.payload.json")))
		res := h.ApplyPolled([]*event.Event{polled(t, "in_progress", 1, at, nil)}, hub.Found{})
		if res.Recovered != 1 || res.Fanout != 1 {
			t.Fatalf("result %+v", res)
		}
		if got := s.lines(); len(got) != 2 {
			t.Fatalf("lines %v", got)
		}
		st := h.Status()
		if st.Reconcile != nil {
			t.Error("reconcile object present before SetReconcile")
		}
		h.SetReconcile(hub.ReconcileReport{State: "ok"})
		if r := h.Status().Reconcile; r.Recovered != 1 || r.RecoveredSinceDelivery != 1 {
			t.Errorf("reconcile %+v", r)
		}
		if st.LastDeliveryAt != nil {
			t.Error("a poll set last_delivery_at")
		}
		// A higher attempt recovers too.
		if res := h.ApplyPolled([]*event.Event{polled(t, "queued", 2, at, nil)}, hub.Found{}); res.Recovered != 1 {
			t.Errorf("attempt 2: %+v", res)
		}
	})

	t.Run("same pending state: refresh, no fan-out, wire updated_at kept", func(t *testing.T) {
		h, c := newHub()
		s := &sink{}
		subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA})
		first := ev(t, testkit.InProgress(t))
		h.Ingest(first)
		h.Saved(h.Export(), nil)
		before := rejections(h)
		c.add(time.Minute)
		newer := c.now().Add(-10 * time.Second)
		res := h.ApplyPolled([]*event.Event{polled(t, "in_progress", 1, newer, nil)}, hub.Found{})
		if res.Refreshed != 1 || res.Fanout != 0 || len(s.lines()) != 1 {
			t.Fatalf("result %+v lines %v", res, s.lines())
		}
		sameCounts(t, "refresh", before, rejections(h))
		if h.Dirty() {
			t.Error("a refresh inside the hour marked the hub dirty")
		}
		snap := h.Export()
		r := snap.Runs[0]
		if !r.Event.UpdatedAt.Equal(first.UpdatedAt) || !r.ActivityAt.Equal(newer) || !r.PolledAt.Equal(c.now()) || !r.Seen.Equal(c.now()) {
			t.Errorf("run %+v", r)
		}
		// What wait --after compares: the replayed state keeps the
		// webhook's updated_at, so the cursor sees nothing new.
		_, replays := subscribe(t, h, &sink{}, hub.SubRequest{SHA: testkit.SHA})
		if len(replays) != 1 || !replays[0].UpdatedAt.Equal(first.UpdatedAt) {
			t.Errorf("replay %+v", replays)
		}
		// The same poll again, as webhook would retry it, is still a
		// refresh and not a duplicate: nothing went into the dedupe set.
		res = h.ApplyPolled([]*event.Event{polled(t, "in_progress", 1, newer, nil)}, hub.Found{})
		if res.Refreshed != 1 {
			t.Errorf("second refresh %+v", res)
		}
		sameCounts(t, "second refresh", before, rejections(h))
	})

	t.Run("same completed state: ignored, seen kept", func(t *testing.T) {
		h, c := newHub()
		h.Ingest(ev(t, testkit.Fixture(t, "completed.payload.json")))
		h.Saved(h.Export(), nil)
		seen := h.Export().Runs[0].Seen
		before := rejections(h)
		c.add(2 * time.Hour)
		res := h.ApplyPolled([]*event.Event{polled(t, "completed", 1, at, nil)}, hub.Found{})
		if res.Ignored != 1 {
			t.Fatalf("result %+v", res)
		}
		if got := h.Export().Runs[0].Seen; !got.Equal(seen) {
			t.Errorf("seen moved to %s", got)
		}
		if h.Dirty() {
			t.Error("dirty")
		}
		sameCounts(t, "completed", before, rejections(h))
	})

	t.Run("higher cached, lower polled: ignored", func(t *testing.T) {
		h, _ := newHub()
		s := &sink{}
		subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA})
		h.Ingest(ev(t, testkit.InProgress(t)))
		h.Saved(h.Export(), nil)
		before := rejections(h)
		res := h.ApplyPolled([]*event.Event{polled(t, "queued", 1, at, nil)}, hub.Found{})
		if res.Ignored != 1 || len(s.lines()) != 1 || h.Dirty() {
			t.Fatalf("result %+v lines %v", res, s.lines())
		}
		sameCounts(t, "lower", before, rejections(h))
	})

	t.Run("uncached rows", func(t *testing.T) {
		h, c := newHub()
		s := &sink{}
		subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA})
		c.add(time.Hour)
		subscribe(t, h, s, hub.SubRequest{Workflow: testkit.Workflow})
		subscribe(t, h, s, hub.SubRequest{PR: 7})
		sha := shaSel(h)
		var wf, pr *hub.Selector
		for _, sel := range h.PollSet().Selectors {
			switch {
			case sel.Workflow != "":
				wf = &sel
			case sel.PR != 0:
				pr = &sel
			}
		}
		now := c.now()
		cases := []struct {
			name string
			e    *event.Event
			f    hub.Found
			want string
		}{
			{"pending found by sha", polled(t, "queued", 1, now, withID(1)), hub.Found{Selector: sha}, "added"},
			{"completed by sha within 24h", polled(t, "completed", 1, now.Add(-23*time.Hour), withID(2)), hub.Found{Selector: sha}, "added"},
			{"completed by sha past 24h", polled(t, "completed", 1, now.Add(-25*time.Hour), withID(3)), hub.Found{Selector: sha}, "ignored"},
			{"completed by workflow before its subscription", polled(t, "completed", 1, wf.Since.Add(-time.Minute), withID(4)), hub.Found{Selector: wf}, "ignored"},
			{"completed by workflow after its subscription", polled(t, "completed", 1, wf.Since.Add(time.Minute), withID(5)), hub.Found{Selector: wf}, "added"},
			{"completed by pr within 24h", polled(t, "completed", 1, now.Add(-time.Hour), withID(6)), hub.Found{Selector: pr}, "added"},
			{"uncached from a tracked GET", polled(t, "in_progress", 1, now, withID(7)), hub.Found{}, "ignored"},
			{"not matching the selector", polled(t, "queued", 1, now, func(r map[string]any) { r["id"] = 8; r["name"] = "other" }), hub.Found{Selector: wf}, "ignored"},
		}
		for _, c := range cases {
			before := rejections(h)
			res := h.ApplyPolled([]*event.Event{c.e}, c.f)
			got := "ignored"
			if res.Added == 1 {
				got = "added"
			}
			if got != c.want || res.Rejected != 0 {
				t.Errorf("%s: %+v, want %s", c.name, res, c.want)
			}
			if c.want == "ignored" {
				sameCounts(t, c.name, before, rejections(h))
			}
		}
	})
}

// The freshness gate (hotspot): only the poll path may skip it, only for
// an uncached run that is still pending.
func TestPolledFreshnessExemption(t *testing.T) {
	h, c := newHub()
	c.add(3 * 24 * time.Hour) // every fixture time is now 3 days old
	s := &sink{}
	subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA})

	if v, _ := h.Ingest(ev(t, testkit.Fixture(t, "requested.payload.json"))); v != hub.Stale {
		t.Fatalf("stale webhook = %s, want stale", v)
	}
	// A webhook carrying a poll-style event (FromRun output) is still
	// gated: the exemption is not derived from the event.
	if v, _ := h.Ingest(polled(t, "queued", 2, testkit.Now, nil)); v != hub.Stale {
		t.Fatalf("Ingest of a poll event = %s, want stale", v)
	}
	sel := shaSel(h)
	if res := h.ApplyPolled([]*event.Event{polled(t, "completed", 3, testkit.Now, nil)}, hub.Found{Selector: sel}); res.Ignored != 1 || res.Added != 0 {
		t.Fatalf("stale polled completed: %+v", res)
	}
	if res := h.ApplyPolled([]*event.Event{polled(t, "queued", 4, testkit.Now, nil)}, hub.Found{Selector: sel}); res.Added != 1 {
		t.Fatalf("stale polled pending: %+v", res)
	}
	if got := s.lines(); len(got) != 1 {
		t.Fatalf("lines %v", got)
	}
	if n := h.Status().Rejections["stale"]; n != 2 {
		t.Errorf("stale counter %d, want 2 (the two Ingest calls)", n)
	}
}

// B30: PRs carry forward from the cache when the response lists none, and
// a pr selector's number joins the run it found.
func TestApplyPolledPRs(t *testing.T) {
	h, _ := newHub()
	byPR := &sink{}
	subscribe(t, h, byPR, hub.SubRequest{PR: testkit.PR})
	withPR := testkit.Mutate(t, testkit.Fixture(t, "requested.payload.json"), func(p map[string]any) {
		testkit.Run(p)["pull_requests"] = []any{map[string]any{"number": testkit.PR}}
	})
	h.Ingest(ev(t, withPR))
	res := h.ApplyPolled([]*event.Event{polled(t, "in_progress", 1, testkit.Now, nil)}, hub.Found{})
	if res.Recovered != 1 || len(byPR.lines()) != 2 {
		t.Fatalf("carry-forward: %+v, lines %v", res, byPR.lines())
	}
	if prs := byPR.got[1].PRs; len(prs) != 1 || prs[0] != testkit.PR {
		t.Errorf("recovered PRs %v", prs)
	}

	other := &sink{}
	subscribe(t, h, other, hub.SubRequest{PR: 99})
	var sel *hub.Selector
	for _, s := range h.PollSet().Selectors {
		if s.PR == 99 {
			sel = &s
		}
	}
	e := polled(t, "queued", 1, testkit.Now, withID(77))
	if res := h.ApplyPolled([]*event.Event{e}, hub.Found{Selector: sel}); res.Added != 1 || len(other.lines()) != 1 {
		t.Fatalf("pr selector: %+v", res)
	}
}

// A webhook with an empty pull_requests keeps the PR a poll tied the run
// to, so a pr subscriber still hears the completion.
func TestWebhookKeepsPolledPRs(t *testing.T) {
	h, _ := newHub()
	byPR := &sink{}
	subscribe(t, h, byPR, hub.SubRequest{PR: 99})
	var sel *hub.Selector
	for _, s := range h.PollSet().Selectors {
		if s.PR == 99 {
			sel = &s
		}
	}
	if res := h.ApplyPolled([]*event.Event{polled(t, "queued", 1, testkit.Now, nil)}, hub.Found{Selector: sel}); res.Added != 1 {
		t.Fatalf("poll: %+v", res)
	}
	noPRs := testkit.Mutate(t, testkit.Fixture(t, "completed.payload.json"), func(p map[string]any) {
		testkit.Run(p)["pull_requests"] = []any{}
	})
	if v, n := h.Ingest(ev(t, noPRs)); v != hub.Delivered || n != 1 {
		t.Fatalf("webhook: %v, fanout %d", v, n)
	}
	if got := byPR.lines(); len(got) != 2 {
		t.Fatalf("pr subscriber lines %v", got)
	}
	if prs := byPR.got[1].PRs; len(prs) != 1 || prs[0] != 99 {
		t.Errorf("completed PRs %v", prs)
	}
}

// Merging the cached PRs never cuts a webhook's own list: a subscriber
// on its 70th PR still gets the completed event.
func TestWebhookKeepsOwnPRsPastCap(t *testing.T) {
	h, _ := newHub()
	s := &sink{}
	subscribe(t, h, s, hub.SubRequest{PR: 70})
	for _, name := range []string{"requested", "completed"} {
		body := testkit.Mutate(t, testkit.Fixture(t, name+".payload.json"), func(p map[string]any) {
			testkit.Run(p)["pull_requests"] = manyPRs(70)
		})
		if v, _ := h.Ingest(ev(t, body)); v != hub.Delivered {
			t.Fatalf("%s: %v", name, v)
		}
	}
	if got := s.lines(); len(got) != 2 {
		t.Errorf("subscriber on PR 70 got %d lines, want 2", len(got))
	}
}

// A cached run past RunTTL that no sweep has removed yet counts as
// uncached, so a poll can track it again instead of being superseded by it.
func TestApplyPolledExpiredEntry(t *testing.T) {
	h, c := newHub()
	h.Ingest(ev(t, testkit.Fixture(t, "requested.payload.json")))
	c.add(hub.RunTTL + time.Hour)
	s := &sink{}
	subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA})
	res := h.ApplyPolled([]*event.Event{polled(t, "queued", 1, c.now(), nil)}, hub.Found{Selector: shaSel(h)})
	if res.Added != 1 || len(s.lines()) != 1 {
		t.Fatalf("result %+v, lines %v", res, s.lines())
	}
	if runs := h.PollSet().Runs; len(runs) != 1 {
		t.Errorf("tracked runs %v", runs)
	}
}

// B30: at most NewPerSelector uncached runs per result, newest first.
func TestApplyPolledNewCap(t *testing.T) {
	h, _ := newHub()
	s := &sink{}
	subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA})
	var evs []*event.Event
	for i := range 12 {
		e := polled(t, "queued", 1, testkit.Now.Add(time.Duration(i)*time.Second), withID(int64(100+i)))
		evs = append(evs, e)
	}
	res := h.ApplyPolled(evs, hub.Found{Selector: shaSel(h)})
	if res.Added != hub.NewPerSelector || res.Deferred != 2 {
		t.Fatalf("result %+v", res)
	}
	for _, e := range s.got {
		if e.RunID < evs[2].RunID {
			t.Errorf("run %d taken before a newer one", e.RunID)
		}
	}
	res = h.ApplyPolled(evs, hub.Found{Selector: shaSel(h)})
	if res.Added != 2 || res.Refreshed != 10 || res.Deferred != 0 {
		t.Errorf("next cycle %+v", res)
	}
}

// Section 4.2: selectors are distinct across sinks with the earliest
// subscription time; tracked runs are cached, pending and matched.
func TestPollSet(t *testing.T) {
	h, c := newHub()
	if !h.PollSet().Empty() {
		t.Fatal("empty hub has a poll set")
	}
	a, b := &sink{}, &sink{}
	subscribe(t, h, a, hub.SubRequest{SHA: testkit.SHA})
	first := c.now()
	c.add(time.Minute)
	subscribe(t, h, b, hub.SubRequest{SHA: testkit.SHA})
	subscribe(t, h, b, hub.SubRequest{Workflow: testkit.Workflow, TTLMinutes: 1})
	h.Ingest(ev(t, testkit.InProgress(t)))
	done := testkit.Mutate(t, testkit.Fixture(t, "completed.payload.json"), func(p map[string]any) { testkit.Run(p)["id"] = 5 })
	h.Ingest(ev(t, done))

	ps := h.PollSet()
	if len(ps.Selectors) != 2 || len(ps.Runs) != 1 || ps.Runs[0].RunID != testkit.RunID {
		t.Fatalf("poll set %+v", ps)
	}
	if s := shaSel(h); !s.Since.Equal(first) {
		t.Errorf("since %s, want %s", s.Since, first)
	}
	c.add(time.Minute) // the workflow sub expires
	if ps := h.PollSet(); len(ps.Selectors) != 1 {
		t.Errorf("expired selector kept: %+v", ps.Selectors)
	}
	h.Drop(a)
	h.Drop(b)
	if ps := h.PollSet(); !ps.Empty() {
		t.Errorf("runs tracked with no subscription: %+v", ps)
	}
}

// recovered_since_delivery resets on a verified delivery, and the
// reconciler's report cannot overwrite the hub's counters.
func TestRecoveredSinceDelivery(t *testing.T) {
	h, _ := newHub()
	subscribe(t, h, &sink{}, hub.SubRequest{SHA: testkit.SHA})
	h.SetReconcile(hub.ReconcileReport{State: "ok", Calls: 3})
	h.Ingest(ev(t, testkit.Fixture(t, "requested.payload.json")))
	h.ApplyPolled([]*event.Event{polled(t, "in_progress", 1, testkit.Now, nil)}, hub.Found{})
	h.ApplyPolled([]*event.Event{polled(t, "completed", 1, testkit.Now, nil)}, hub.Found{})
	h.SetReconcile(hub.ReconcileReport{State: "ok", Calls: 5, LastError: "http 502"})
	r := h.Status().Reconcile
	if r.Recovered != 2 || r.RecoveredSinceDelivery != 2 || r.Calls != 5 || *r.LastError != "http 502" || r.LastOKAt != nil {
		t.Fatalf("reconcile %+v", r)
	}
	h.RecordDelivery()
	if r := h.Status().Reconcile; r.Recovered != 2 || r.RecoveredSinceDelivery != 0 {
		t.Errorf("after delivery %+v", r)
	}
}
