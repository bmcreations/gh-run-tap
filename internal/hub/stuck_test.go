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
	if res := h.FireStuck(); res.Fired != 0 || len(s.events()) != 0 {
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
	res := h.FireStuck()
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
		if res := h.FireStuck(); res.Fired != 0 {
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
	if res := h.FireStuck(); res.Fired != 0 {
		t.Fatalf("in_progress fired at 31 min: %+v", res)
	}
	c.add(30 * time.Minute)
	pollAt(t, h, "in_progress", u2, nil)
	if res := h.FireStuck(); res.Fired != 1 {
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
	if res := h.FireStuck(); res.Fired != 0 {
		t.Fatalf("fired with no poll: %+v", res)
	}
	pollAt(t, h, "queued", c.now().Add(-hub.StuckRequested+time.Second), nil)
	if res := h.FireStuck(); res.Fired != 0 {
		t.Fatalf("fired a second early: %+v", res)
	}
	pollAt(t, h, "completed", c.now().Add(-5*time.Hour), nil)
	if res := h.FireStuck(); res.Fired != 0 {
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

	res := h.FireStuck()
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
	res = h.FireStuck()
	if res.Fired != 1 || res.Deferred != 0 {
		t.Fatalf("second cycle %+v", res)
	}
	if got := s.events(); len(got) != 1 || got[0].RunID != 101 {
		t.Errorf("second cycle notices %v", s.lines())
	}
	if res := h.FireStuck(); res.Fired != 0 {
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
	if res := h.FireStuck(); res.Fired != 1 {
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
	if res := h2.FireStuck(); res.Fired != 0 || len(s.events()) != 0 {
		t.Errorf("restored hub fired again: %+v %v", res, s.lines())
	}
}
