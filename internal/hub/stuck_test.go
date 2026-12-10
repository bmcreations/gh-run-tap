package hub_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

// pollAt applies one 200 poll of the fixture run in status, with
// updated_at u, at the hub's current time.
func pollAt(t *testing.T, h *hub.Hub, status string, u time.Time, mutate func(map[string]any)) hub.PollResult {
	t.Helper()
	return h.ApplyPolled([]*event.Event{polled(t, status, 1, u, mutate)}, hub.Found{})
}

func (s *sink) events() []*event.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*event.Event(nil), s.got...)
}

func (s *sink) reset() { s.mu.Lock(); s.got = nil; s.mu.Unlock() }

// B36: none before the threshold, exactly one per attempt and state, a
// late subscriber's replay carries stuck_s, and a transition clears it.
// The notice skips the dedupe set and the rank check, and marks the hub
// dirty.
func TestStuckNotice(t *testing.T) {
	h, c := newHub()
	h.SetReconcile(hub.ReconcileReport{State: "ok"})
	s := &sink{}
	subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA})
	h.Ingest(ev(t, testkit.Fixture(t, "requested.payload.json")))
	s.reset()
	u := testkit.Now.Add(-time.Minute)

	// 14 min of quiet: under the requested threshold.
	c.add(13 * time.Minute)
	pollAt(t, h, "queued", u, nil)
	if res := h.FireStuck(c.now()); res.Fired != 0 || len(s.events()) != 0 {
		t.Fatalf("fired before the threshold: %+v %v", res, s.lines())
	}

	h.Saved(h.Export(), nil)
	dedupe := len(h.Export().Dedupe)
	before := rejections(h)
	c.add(time.Minute) // now 15 min after u
	pollAt(t, h, "queued", u, nil)
	if h.Dirty() {
		t.Fatal("a refresh inside the hour grain made the hub dirty")
	}
	res := h.FireStuck(c.now())
	if res.Fired != 1 || res.Fanout != 1 || res.Deferred != 0 {
		t.Fatalf("result %+v", res)
	}
	got := s.events()
	if len(got) != 1 {
		t.Fatalf("notices %v", s.lines())
	}
	n := got[0]
	polledAt := testkit.Now.Add(14 * time.Minute)
	want := fmt.Sprintf("test requested (stuck 15m) https://github.com/%s/actions/runs/%d", testkit.Repo, testkit.RunID)
	if n.Line != want || n.StuckS != 900 || n.PolledAt == nil || !n.PolledAt.Equal(polledAt) || n.Replay ||
		n.Delivery != fmt.Sprintf("poll-%d-1-1-s", testkit.RunID) || len(n.SubIDs) != 1 {
		t.Fatalf("notice %+v", n)
	}
	if !h.Dirty() {
		t.Error("setting stuck_at left the hub clean")
	}
	if len(h.Export().Dedupe) != dedupe {
		t.Error("the notice added a dedupe entry")
	}
	sameCounts(t, "notice", before, rejections(h))
	if r := h.Status().Reconcile; r == nil || r.Stuck != 1 {
		t.Errorf("reconcile status %+v", r)
	}
	if snap := h.Export(); snap.Runs[0].StuckAt == nil || !snap.Runs[0].StuckAt.Equal(polledAt) {
		t.Errorf("stuck_at %v", snap.Runs[0].StuckAt)
	}

	// Once per attempt and state: more polls fire nothing.
	for range 3 {
		c.add(time.Hour)
		pollAt(t, h, "queued", u, nil)
		if res := h.FireStuck(c.now()); res.Fired != 0 {
			t.Fatalf("fired again: %+v", res)
		}
	}
	if len(s.events()) != 1 {
		t.Fatalf("lines %v", s.lines())
	}

	// A late subscriber's replay carries stuck_s measured to now.
	late := &sink{}
	_, replays := subscribe(t, h, late, hub.SubRequest{SHA: testkit.SHA})
	if len(replays) != 1 {
		t.Fatalf("replays %d", len(replays))
	}
	r := replays[0]
	if r.StuckS != int64(c.now().Sub(u)/time.Second) || r.PolledAt == nil || !r.Replay ||
		!strings.HasPrefix(r.Line, "test requested (stuck 3h15m) (replay, ") {
		t.Errorf("replay %+v", r)
	}

	// A transition clears it; the new state can be stuck once in turn.
	s.reset()
	u2 := c.now().Add(-time.Minute)
	if res := pollAt(t, h, "in_progress", u2, nil); res.Recovered != 1 {
		t.Fatalf("transition %+v", res)
	}
	if got := s.events(); len(got) != 1 || got[0].StuckS != 0 || got[0].PolledAt != nil {
		t.Fatalf("transition events %+v", got)
	}
	if _, replays := subscribe(t, h, &sink{}, hub.SubRequest{SHA: testkit.SHA}); replays[0].StuckS != 0 || replays[0].PolledAt != nil {
		t.Errorf("replay after the transition %+v", replays[0])
	}
	if snap := h.Export(); snap.Runs[0].StuckAt != nil {
		t.Errorf("stuck_at survived the transition: %v", snap.Runs[0].StuckAt)
	}
	s.reset()
	c.add(30 * time.Minute)
	pollAt(t, h, "in_progress", u2, nil)
	if res := h.FireStuck(c.now()); res.Fired != 0 {
		t.Fatalf("in_progress fired at 31 min: %+v", res)
	}
	c.add(30 * time.Minute)
	pollAt(t, h, "in_progress", u2, nil)
	if res := h.FireStuck(c.now()); res.Fired != 1 {
		t.Fatalf("in_progress at 61 min: %+v", res)
	}
	if got := s.lines(); len(got) != 1 || !strings.HasPrefix(got[0], "test in_progress (stuck 1h1m) ") {
		t.Errorf("in_progress notice %q", got)
	}
}

// B36: the notice needs a confirming poll. A run that sits in the cache
// past the threshold with no poll, or a completed run, never fires; nor
// does a run whose poll found it at its threshold minus a second.
func TestStuckNeedsConfirmingPoll(t *testing.T) {
	h, c := newHub()
	s := &sink{}
	subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA})
	h.Ingest(ev(t, testkit.Fixture(t, "requested.payload.json")))
	c.add(2 * time.Hour)
	if res := h.FireStuck(c.now()); res.Fired != 0 {
		t.Fatalf("fired with no poll: %+v", res)
	}
	pollAt(t, h, "queued", c.now().Add(-hub.StuckRequested+time.Second), nil)
	if res := h.FireStuck(c.now()); res.Fired != 0 {
		t.Fatalf("fired a second early: %+v", res)
	}
	pollAt(t, h, "completed", c.now().Add(-5*time.Hour), nil)
	if res := h.FireStuck(c.now()); res.Fired != 0 {
		t.Fatalf("fired for a completed run: %+v", res)
	}
}

// B36: at most StuckPerCycle notices per call, oldest activity first; the
// sixth waits for the next cycle.
func TestStuckPerCycle(t *testing.T) {
	h, c := newHub()
	s := &sink{}
	subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA})
	sel := shaSel(h)
	var evs []*event.Event
	for i := range 6 {
		// Run 106 is the oldest, run 101 the newest.
		evs = append(evs, polled(t, "queued", 1, c.now().Add(-time.Duration(i)*time.Second), withID(int64(100+i+1))))
	}
	if res := h.ApplyPolled(evs, hub.Found{Selector: sel}); res.Added != 6 {
		t.Fatalf("added %+v", res)
	}
	s.reset()
	c.add(time.Hour)
	var again []*event.Event
	for _, e := range evs {
		again = append(again, polled(t, "queued", 1, e.UpdatedAt, withID(e.RunID)))
	}
	h.ApplyPolled(again, hub.Found{Selector: sel})

	res := h.FireStuck(c.now())
	if res.Fired != hub.StuckPerCycle || res.Deferred != 1 {
		t.Fatalf("first cycle %+v", res)
	}
	var ids []int64
	for _, e := range s.events() {
		ids = append(ids, e.RunID)
	}
	if fmt.Sprint(ids) != "[106 105 104 103 102]" {
		t.Errorf("order %v, want oldest activity first", ids)
	}
	s.reset()
	res = h.FireStuck(c.now())
	if res.Fired != 1 || res.Deferred != 0 {
		t.Fatalf("second cycle %+v", res)
	}
	if got := s.events(); len(got) != 1 || got[0].RunID != 101 {
		t.Errorf("second cycle notices %v", s.lines())
	}
	if res := h.FireStuck(c.now()); res.Fired != 0 {
		t.Errorf("third cycle %+v", res)
	}
}

// B36: a restart does not fire the notice again. stuck_at comes back from
// the snapshot, and a 200 poll after the restore fires nothing.
func TestStuckAfterRestore(t *testing.T) {
	h, c := newHub()
	subscribe(t, h, &sink{}, hub.SubRequest{SHA: testkit.SHA})
	h.Ingest(ev(t, testkit.Fixture(t, "requested.payload.json")))
	u := testkit.Now.Add(-time.Minute)
	c.add(20 * time.Minute)
	pollAt(t, h, "queued", u, nil)
	if res := h.FireStuck(c.now()); res.Fired != 1 {
		t.Fatalf("fired %+v", res)
	}
	b := marshal(t, h.Export())

	c.add(time.Minute)
	h2 := hub.New(c.now)
	restore(t, h2, b)
	s := &sink{}
	_, replays := subscribe(t, h2, s, hub.SubRequest{SHA: testkit.SHA})
	if len(replays) != 1 || replays[0].StuckS != 22*60 {
		t.Fatalf("replays %+v", replays)
	}
	pollAt(t, h2, "queued", u, nil)
	if res := h2.FireStuck(c.now()); res.Fired != 0 || len(s.events()) != 0 {
		t.Errorf("restored hub fired again: %+v %v", res, s.lines())
	}
}

// A poll after the notice can move updated_at without a transition. The
// latch holds, so nothing fires again, but a replay must not claim a stuck
// age under the threshold: it carries stuck_s only while the latest poll
// still finds the run unchanged for the threshold.
func TestStuckReplayBelowThreshold(t *testing.T) {
	h, c := newHub()
	s := &sink{}
	subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA})
	h.Ingest(ev(t, testkit.Fixture(t, "requested.payload.json")))
	u := testkit.Now.Add(-time.Minute)
	c.add(20 * time.Minute)
	pollAt(t, h, "queued", u, nil)
	if res := h.FireStuck(c.now()); res.Fired != 1 {
		t.Fatalf("fired %+v", res)
	}

	c.add(time.Minute)
	moved := c.now().Add(-time.Minute)
	pollAt(t, h, "queued", moved, nil)
	if res := h.FireStuck(c.now()); res.Fired != 0 {
		t.Fatalf("refired after updated_at moved: %+v", res)
	}
	_, replays := subscribe(t, h, &sink{}, hub.SubRequest{SHA: testkit.SHA})
	if len(replays) != 1 || replays[0].StuckS != 0 || replays[0].PolledAt != nil || strings.Contains(replays[0].Line, "(stuck ") {
		t.Fatalf("replay under the threshold %+v", replays[0])
	}

	c.add(hub.StuckRequested)
	pollAt(t, h, "queued", moved, nil)
	if res := h.FireStuck(c.now()); res.Fired != 0 {
		t.Fatalf("latched state fired again: %+v", res)
	}
	_, replays = subscribe(t, h, &sink{}, hub.SubRequest{SHA: testkit.SHA})
	if len(replays) != 1 || replays[0].StuckS != int64((hub.StuckRequested+time.Minute)/time.Second) {
		t.Fatalf("replay back over the threshold %+v", replays[0])
	}
}

// FireStuck takes only a confirmation made in the current cycle: a run
// confirmed by an earlier cycle's poll waits for its next poll.
func TestStuckNeedsCurrentCycle(t *testing.T) {
	h, c := newHub()
	s := &sink{}
	subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA})
	h.Ingest(ev(t, testkit.Fixture(t, "requested.payload.json")))
	s.reset()
	u := testkit.Now.Add(-time.Minute)
	c.add(20 * time.Minute)
	pollAt(t, h, "queued", u, nil)
	c.add(time.Minute)
	if res := h.FireStuck(c.now()); res.Fired != 0 || len(s.events()) != 0 {
		t.Fatalf("fired from an earlier cycle's poll: %+v", res)
	}
	pollAt(t, h, "queued", u, nil)
	if res := h.FireStuck(c.now()); res.Fired != 1 {
		t.Fatalf("current cycle %+v", res)
	}
}

// A stuck run no subscription matches is latched without a notice: it
// takes no slot from the per-cycle cap and does not count in status, and a
// later subscriber's replay still carries stuck_s.
func TestStuckUnwatched(t *testing.T) {
	h, c := newHub()
	h.SetReconcile(hub.ReconcileReport{State: "ok"})
	s := &sink{}
	subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA})
	other := strings.Repeat("b", 40)
	// A subscription on other lets its runs into the cache; dropping it
	// leaves them cached with no subscriber.
	tmp := &sink{}
	subscribe(t, h, tmp, hub.SubRequest{SHA: other})
	var otherSel, ownSel *hub.Selector
	for _, sel := range h.PollSet().Selectors {
		switch sel.SHA {
		case other:
			otherSel = &sel
		case testkit.SHA:
			ownSel = &sel
		}
	}
	if otherSel == nil || ownSel == nil {
		t.Fatal("selectors missing")
	}
	var unwatched, watched []*event.Event
	for i := range hub.StuckPerCycle + 1 {
		// Runs 201 to 206, unwatched, are older than the watched 301 to 305.
		unwatched = append(unwatched, polled(t, "queued", 1, c.now().Add(-time.Hour), func(r map[string]any) {
			r["id"] = int64(201 + i)
			r["head_sha"] = other
		}))
	}
	for i := range hub.StuckPerCycle {
		watched = append(watched, polled(t, "queued", 1, c.now(), withID(int64(301+i))))
	}
	if res := h.ApplyPolled(unwatched, hub.Found{Selector: otherSel}); res.Added != len(unwatched) {
		t.Fatalf("unwatched added %+v", res)
	}
	if res := h.ApplyPolled(watched, hub.Found{Selector: ownSel}); res.Added != len(watched) {
		t.Fatalf("watched added %+v", res)
	}
	h.Drop(tmp)
	evs := append(unwatched, watched...)
	s.reset()
	c.add(time.Hour)
	var again []*event.Event
	for _, e := range evs {
		again = append(again, e.Clone())
	}
	h.ApplyPolled(again, hub.Found{})

	res := h.FireStuck(c.now())
	if res.Fired != hub.StuckPerCycle || res.Unwatched != hub.StuckPerCycle+1 || res.Deferred != 0 {
		t.Fatalf("result %+v", res)
	}
	if n := len(s.events()); n != hub.StuckPerCycle {
		t.Fatalf("delivered %d notices", n)
	}
	if got := h.Status().Reconcile.Stuck; got != hub.StuckPerCycle {
		t.Errorf("reconcile.stuck %d, want only delivered notices", got)
	}
	_, replays := subscribe(t, h, &sink{}, hub.SubRequest{SHA: other})
	if len(replays) != hub.StuckPerCycle+1 || replays[0].StuckS == 0 {
		t.Fatalf("unwatched replays %+v", replays)
	}
	if res := h.FireStuck(c.now()); res.Fired != 0 || res.Unwatched != 0 {
		t.Errorf("second call %+v", res)
	}
}

// Restore keeps stuck_at only where the hub could have set it: a state
// with a threshold and a confirming poll. A run that changed while the
// daemon was down is cleared by its first poll after the restart.
func TestStuckRestoreRevalidates(t *testing.T) {
	h, c := newHub()
	subscribe(t, h, &sink{}, hub.SubRequest{SHA: testkit.SHA})
	h.Ingest(ev(t, testkit.Fixture(t, "requested.payload.json")))
	u := testkit.Now.Add(-time.Minute)
	c.add(20 * time.Minute)
	pollAt(t, h, "queued", u, nil)
	if res := h.FireStuck(c.now()); res.Fired != 1 {
		t.Fatalf("fired %+v", res)
	}
	good := h.Export()
	if good.Runs[0].StuckAt == nil {
		t.Fatal("no stuck_at to restore")
	}

	t.Run("no polled_at", func(t *testing.T) {
		snap := h.Export()
		snap.Runs[0].PolledAt = nil
		h2 := hub.New(c.now)
		restore(t, h2, marshal(t, snap))
		if got := h2.Export().Runs[0].StuckAt; got != nil {
			t.Errorf("stuck_at kept with no polled_at: %v", got)
		}
	})
	t.Run("completed", func(t *testing.T) {
		snap := h.Export()
		snap.Runs[0].Event.Action = "completed"
		snap.Runs[0].Event.Status = "completed"
		ok := "success"
		snap.Runs[0].Event.Conclusion = &ok
		h2 := hub.New(c.now)
		restore(t, h2, marshal(t, snap))
		if got := h2.Export().Runs[0].StuckAt; got != nil {
			t.Errorf("stuck_at kept on a completed run: %v", got)
		}
	})
	t.Run("changed during downtime", func(t *testing.T) {
		h2 := hub.New(c.now)
		restore(t, h2, marshal(t, good))
		c.add(10 * time.Minute)
		s := &sink{}
		subscribe(t, h2, s, hub.SubRequest{SHA: testkit.SHA})
		s.reset()
		pollAt(t, h2, "in_progress", c.now().Add(-5*time.Minute), nil)
		if got := h2.Export().Runs[0].StuckAt; got != nil {
			t.Errorf("stuck_at survived the transition: %v", got)
		}
		evs := s.events()
		if len(evs) != 1 || evs[0].Action != "in_progress" || evs[0].StuckS != 0 {
			t.Fatalf("after the restart %v", s.lines())
		}
		_, replays := subscribe(t, h2, &sink{}, hub.SubRequest{SHA: testkit.SHA})
		if len(replays) != 1 || replays[0].StuckS != 0 {
			t.Errorf("replay %+v", replays)
		}
	})
}

// A latch set while no subscription matched sent nothing. When a later
// poll sees updated_at move, the latch is dropped, so a subscriber that
// arrives afterwards gets a notice for the next stall. The flag survives
// a restart. A latch that did notify holds (TestStuckReplayBelowThreshold).
func TestStuckUnsentLatchClears(t *testing.T) {
	h, c := newHub()
	tmp := &sink{}
	subscribe(t, h, tmp, hub.SubRequest{SHA: testkit.SHA})
	h.Ingest(ev(t, testkit.Fixture(t, "requested.payload.json")))
	h.Drop(tmp)
	u := testkit.Now.Add(-time.Minute)
	c.add(20 * time.Minute)
	pollAt(t, h, "queued", u, nil)
	if res := h.FireStuck(c.now()); res.Unwatched != 1 || res.Fired != 0 {
		t.Fatalf("latch %+v, want one unwatched", res)
	}
	b := marshal(t, h.Export())
	if !strings.Contains(string(b), `"stuck_unsent":true`) {
		t.Fatalf("snapshot lacks stuck_unsent: %s", b)
	}
	h2 := hub.New(c.now)
	restore(t, h2, b)

	c.add(time.Minute)
	moved := c.now().Add(-time.Minute)
	pollAt(t, h2, "queued", moved, nil)
	if res := h2.FireStuck(c.now()); res.Fired != 0 || res.Unwatched != 0 {
		t.Fatalf("fired under the threshold %+v", res)
	}
	d := &sink{}
	_, replays := subscribe(t, h2, d, hub.SubRequest{SHA: testkit.SHA})
	if len(replays) != 1 || replays[0].StuckS != 0 {
		t.Fatalf("replay %+v, want a plain state", replays)
	}

	c.add(50 * time.Minute)
	pollAt(t, h2, "queued", moved, nil)
	if res := h2.FireStuck(c.now()); res.Fired != 1 {
		t.Fatalf("next stall %+v, want one notice", res)
	}
	if got := d.events(); len(got) != 1 || got[0].StuckS != int64(51*60) {
		t.Fatalf("subscriber got %+v", got)
	}
	if strings.Contains(string(marshal(t, h2.Export())), "stuck_unsent") {
		t.Error("a delivered latch is still marked unsent")
	}
}
