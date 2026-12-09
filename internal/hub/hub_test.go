package hub_test

import (
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

type sink struct {
	mu      sync.Mutex
	got     []*event.Event
	expired []string
	closed  bool
}

func (s *sink) Deliver(e *event.Event) { s.mu.Lock(); s.got = append(s.got, e); s.mu.Unlock() }
func (s *sink) Expire(id string)       { s.mu.Lock(); s.expired = append(s.expired, id); s.mu.Unlock() }
func (s *sink) Close()                 { s.mu.Lock(); s.closed = true; s.mu.Unlock() }

func (s *sink) lines() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for _, e := range s.got {
		out = append(out, e.Line)
	}
	return out
}

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time      { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) add(d time.Duration) { c.mu.Lock(); c.t = c.t.Add(d); c.mu.Unlock() }

func newHub() (*hub.Hub, *clock) {
	c := &clock{t: testkit.Now}
	return hub.New(c.now), c
}

var guidN int

func ev(t *testing.T, body []byte) *event.Event {
	t.Helper()
	guidN++
	e, err := event.Normalize(body, "guid-"+strconv.Itoa(guidN))
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func subscribe(t *testing.T, h *hub.Hub, s hub.Sink, r hub.SubRequest) (hub.Subscription, []*event.Event) {
	t.Helper()
	if r.Repo == "" {
		r.Repo = testkit.Repo
	}
	sub, replays, err := h.Subscribe(s, r)
	if err != nil {
		t.Fatal(err)
	}
	return sub, replays
}

// Check 5: the same delivery GUID twice gives one line.
func TestDuplicateDelivery(t *testing.T) {
	h, _ := newHub()
	s := &sink{}
	subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA})
	e, err := event.Normalize(testkit.Fixture(t, "completed.payload.json"), "same-guid")
	if err != nil {
		t.Fatal(err)
	}
	if v, n := h.Ingest(e); v != hub.Delivered || n != 1 {
		t.Fatalf("first = %s/%d", v, n)
	}
	if v, n := h.Ingest(e.Clone()); v != hub.Duplicate || n != 0 {
		t.Fatalf("second = %s/%d", v, n)
	}
	if got := s.lines(); len(got) != 1 {
		t.Fatalf("lines = %v", got)
	}
	if h.Status().Rejections["duplicate"] != 1 {
		t.Errorf("duplicate counter = %d", h.Status().Rejections["duplicate"])
	}
}

// Check 5: completed followed by in_progress gives only completed.
func TestOutOfOrder(t *testing.T) {
	h, _ := newHub()
	s := &sink{}
	subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA})
	h.Ingest(ev(t, testkit.Fixture(t, "completed.payload.json")))
	if v, _ := h.Ingest(ev(t, testkit.InProgress(t))); v != hub.Superseded {
		t.Fatalf("in_progress after completed = %s", v)
	}
	if v, _ := h.Ingest(ev(t, testkit.Fixture(t, "requested.payload.json"))); v != hub.Superseded {
		t.Fatalf("requested after completed = %s", v)
	}
	got := s.lines()
	if len(got) != 1 || got[0] != "test completed/success "+testkit.RunURL {
		t.Fatalf("lines = %v", got)
	}
	if h.Status().Rejections["superseded"] != 2 {
		t.Errorf("superseded counter = %d", h.Status().Rejections["superseded"])
	}
}

func TestInOrder(t *testing.T) {
	h, _ := newHub()
	s := &sink{}
	subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA})
	h.Ingest(ev(t, testkit.Fixture(t, "requested.payload.json")))
	h.Ingest(ev(t, testkit.InProgress(t)))
	h.Ingest(ev(t, testkit.Fixture(t, "completed.payload.json")))
	want := []string{"test requested ", "test in_progress ", "test completed/success "}
	got := s.lines()
	if len(got) != 3 {
		t.Fatalf("lines = %v", got)
	}
	for i := range want {
		if got[i] != want[i]+testkit.RunURL {
			t.Errorf("line %d = %s", i, got[i])
		}
	}
}

func attempt(t *testing.T, name string, n int, updated string) []byte {
	return testkit.Mutate(t, testkit.Fixture(t, name), func(p map[string]any) {
		testkit.Run(p)["run_attempt"] = n
		testkit.Run(p)["updated_at"] = updated
	})
}

// Check 5: an attempt 2 event supersedes attempt 1.
func TestAttemptSupersedes(t *testing.T) {
	h, _ := newHub()
	s := &sink{}
	subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA})
	h.Ingest(ev(t, testkit.Fixture(t, "completed.payload.json")))
	if v, _ := h.Ingest(ev(t, attempt(t, "requested.payload.json", 2, "2020-10-05T16:35:00Z"))); v != hub.Delivered {
		t.Fatalf("attempt 2 requested = %s", v)
	}
	// A late attempt-1 event is now dropped, whatever its action.
	if v, _ := h.Ingest(ev(t, testkit.InProgress(t))); v != hub.Superseded {
		t.Fatalf("attempt 1 after attempt 2 = %s", v)
	}
	got := s.lines()
	if len(got) != 2 || got[1] != "test requested (attempt 2) "+testkit.RunURL {
		t.Fatalf("lines = %v", got)
	}
	// Replay holds the highest attempt only.
	_, replays := subscribe(t, h, &sink{}, hub.SubRequest{SHA: testkit.SHA})
	if len(replays) != 1 || replays[0].Attempt != 2 {
		t.Fatalf("replays = %+v", replays)
	}
}

// Check 5: an event older than the freshness window gives none.
func TestStale(t *testing.T) {
	h, c := newHub()
	c.add(hub.Freshness) // the fixture is now 24h06m old
	s := &sink{}
	subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA})
	if v, _ := h.Ingest(ev(t, testkit.Fixture(t, "completed.payload.json"))); v != hub.Stale {
		t.Fatalf("verdict = %s", v)
	}
	if got := s.lines(); len(got) != 0 {
		t.Fatalf("lines = %v", got)
	}
	if h.Status().Rejections["stale"] != 1 {
		t.Errorf("stale counter = %d", h.Status().Rejections["stale"])
	}
}

// Check 6 at the hub: a subscriber that arrives after the events gets the
// cached state as a replay with its age, and nothing through Deliver.
func TestReplayOnSubscribe(t *testing.T) {
	h, c := newHub()
	h.Ingest(ev(t, testkit.Fixture(t, "requested.payload.json")))
	c.add(time.Minute)
	s := &sink{}
	_, replays := subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA[:7]})
	if len(replays) != 1 {
		t.Fatalf("replays = %d", len(replays))
	}
	r := replays[0]
	// updated_at 16:33:24, now 16:41:00.
	if !r.Replay || r.Line != "test requested (replay, 7m old) "+testkit.RunURL {
		t.Errorf("replay = %v %q", r.Replay, r.Line)
	}
	if len(s.lines()) != 0 {
		t.Errorf("replay was also delivered")
	}
}

func TestMatchRules(t *testing.T) {
	h, _ := newHub()
	type tc struct {
		name string
		r    hub.SubRequest
		hit  bool
	}
	cases := []tc{
		{"full sha", hub.SubRequest{SHA: testkit.SHA}, true},
		{"prefix", hub.SubRequest{SHA: "3484A3F"}, true},
		{"other sha", hub.SubRequest{SHA: "deadbeef"}, false},
		{"pr", hub.SubRequest{PR: testkit.PR}, true},
		{"other pr", hub.SubRequest{PR: 3}, false},
		{"workflow", hub.SubRequest{Workflow: "test"}, true},
		{"workflow case", hub.SubRequest{Workflow: "Test"}, false},
		{"repo case", hub.SubRequest{Repo: "OCTO-ORG/octo-repo", SHA: testkit.SHA}, true},
		{"other repo", hub.SubRequest{Repo: "octo-org/other", SHA: testkit.SHA}, false},
	}
	sinks := make([]*sink, len(cases))
	for i, c := range cases {
		sinks[i] = &sink{}
		subscribe(t, h, sinks[i], c.r)
	}
	h.Ingest(ev(t, testkit.Fixture(t, "completed.with-pull-requests.payload.json")))
	for i, c := range cases {
		if got := len(sinks[i].lines()) == 1; got != c.hit {
			t.Errorf("%s: matched = %v, want %v", c.name, got, c.hit)
		}
	}
}

func TestSubscribeValidation(t *testing.T) {
	h, _ := newHub()
	bad := []hub.SubRequest{
		{Repo: "nope", SHA: testkit.SHA},
		{Repo: testkit.Repo},
		{Repo: testkit.Repo, SHA: testkit.SHA, PR: 2},
		{Repo: testkit.Repo, SHA: "3484a3"},
		{Repo: testkit.Repo, SHA: "xyzxyzx"},
		{Repo: testkit.Repo, PR: -1},
		{Repo: testkit.Repo, Workflow: "\n‮"},
		{Repo: testkit.Repo, SHA: testkit.SHA, TTLMinutes: hub.MaxTTLMinutes + 1},
		{Repo: testkit.Repo, SHA: testkit.SHA, TTLMinutes: -1},
	}
	for _, r := range bad {
		if _, _, err := h.Subscribe(&sink{}, r); !errors.Is(err, hub.ErrBadRequest) {
			t.Errorf("%+v: err = %v", r, err)
		}
	}
	sub, _, err := h.Subscribe(&sink{}, hub.SubRequest{Repo: testkit.Repo, SHA: testkit.SHA})
	if err != nil || !sub.ExpiresAt.Equal(testkit.Now.Add(hub.DefaultTTL)) {
		t.Errorf("default ttl: %v %v", sub.ExpiresAt, err)
	}
}

// Check 11: the 33rd subscription on one connection is refused.
func TestSubscriptionCap(t *testing.T) {
	h, _ := newHub()
	s := &sink{}
	for i := 0; i < hub.SubsPerConn; i++ {
		subscribe(t, h, s, hub.SubRequest{PR: int64(i + 1)})
	}
	if _, _, err := h.Subscribe(s, hub.SubRequest{Repo: testkit.Repo, PR: 99}); !errors.Is(err, hub.ErrTooMany) {
		t.Fatalf("33rd subscribe: err = %v", err)
	}
	// Another connection still has its own 32.
	subscribe(t, h, &sink{}, hub.SubRequest{PR: 99})
}

func TestExpiry(t *testing.T) {
	h, c := newHub()
	s := &sink{}
	sub, _ := subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA, TTLMinutes: 1})
	c.add(2 * time.Minute)
	h.Ingest(ev(t, testkit.Fixture(t, "completed.payload.json")))
	if len(s.lines()) != 0 {
		t.Fatal("expired subscription still matched")
	}
	h.Sweep()
	if len(s.expired) != 1 || s.expired[0] != sub.ID {
		t.Fatalf("expired = %v", s.expired)
	}
	if h.Status().Subscriptions != 0 {
		t.Errorf("subscriptions = %d after sweep", h.Status().Subscriptions)
	}
}

func TestUnsubscribeAndDrop(t *testing.T) {
	h, _ := newHub()
	s := &sink{}
	sub, _ := subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA})
	if h.Unsubscribe(&sink{}, sub.ID) {
		t.Error("another sink removed the subscription")
	}
	if !h.Unsubscribe(s, sub.ID) || h.Unsubscribe(s, sub.ID) {
		t.Error("unsubscribe did not report removal once")
	}
	subscribe(t, h, s, hub.SubRequest{SHA: testkit.SHA})
	h.Drop(s)
	h.Ingest(ev(t, testkit.Fixture(t, "completed.payload.json")))
	if len(s.lines()) != 0 {
		t.Error("dropped sink got an event")
	}
}

func TestRunCacheBound(t *testing.T) {
	h, _ := newHub()
	base := testkit.Fixture(t, "completed.payload.json")
	for i := 1; i <= hub.RunMax+10; i++ {
		body := testkit.Mutate(t, base, func(p map[string]any) { testkit.Run(p)["id"] = i })
		h.Ingest(ev(t, body))
	}
	if n := h.Status().CachedRuns; n != hub.RunMax {
		t.Fatalf("cached runs = %d, want %d", n, hub.RunMax)
	}
}

func TestListShowsRuns(t *testing.T) {
	h, _ := newHub()
	s := &sink{}
	subscribe(t, h, s, hub.SubRequest{Workflow: "test"})
	h.Ingest(ev(t, testkit.Fixture(t, "completed.payload.json")))
	l := h.List(s)
	if len(l) != 1 || len(l[0].Runs) != 1 || l[0].Runs[0].Line != "test completed/success "+testkit.RunURL {
		t.Fatalf("list = %+v", l)
	}
	if h.Status().LastDeliveryAt != nil {
		t.Error("Ingest alone set last_delivery_at; the receiver records it")
	}
}

// The dedupe set holds the last DedupeMax delivery GUIDs for at most
// DedupeTTL: the oldest GUID is forgotten once the set overflows, and any
// GUID once it is older than the TTL.
func TestDedupeCapAndTTL(t *testing.T) {
	h, c := newHub()
	base := ev(t, testkit.Fixture(t, "completed.payload.json"))
	with := func(guid string) *event.Event {
		e := base.Clone()
		e.Delivery = guid
		return e
	}

	h.Ingest(with("first"))
	for i := 1; i < hub.DedupeMax; i++ {
		h.Ingest(with("fill-" + strconv.Itoa(i)))
	}
	if v, _ := h.Ingest(with("first")); v != hub.Duplicate {
		t.Fatalf("first GUID with the set full = %s, want duplicate", v)
	}
	h.Ingest(with("overflow"))
	if v, _ := h.Ingest(with("first")); v == hub.Duplicate {
		t.Fatal("first GUID still a duplicate after the set overflowed")
	}

	h, c = newHub()
	h.Ingest(with("old"))
	c.add(hub.DedupeTTL)
	if v, _ := h.Ingest(with("old")); v != hub.Duplicate {
		t.Fatalf("GUID at exactly the TTL = %s, want duplicate", v)
	}
	c.add(time.Second)
	if v, _ := h.Ingest(with("old")); v == hub.Duplicate {
		t.Fatal("GUID still a duplicate after the TTL")
	}
}

// A subscribe that matches more cached runs than ReplayMax returns only the
// most recent ReplayMax of them, oldest first like an uncapped replay.
func TestReplayCap(t *testing.T) {
	h, _ := newHub()
	const runs = hub.ReplayMax + 44
	base := testkit.Now.Add(-time.Hour)
	for i := 0; i < runs; i++ {
		body := testkit.Mutate(t, testkit.Fixture(t, "completed.payload.json"), func(p map[string]any) {
			testkit.Run(p)["id"] = 1000 + i
			testkit.Run(p)["updated_at"] = base.Add(time.Duration(i) * time.Second).Format(time.RFC3339)
		})
		h.Ingest(ev(t, body))
	}
	_, replays := subscribe(t, h, &sink{}, hub.SubRequest{SHA: testkit.SHA})
	if len(replays) != hub.ReplayMax {
		t.Fatalf("replayed %d runs, want %d", len(replays), hub.ReplayMax)
	}
	if first, last := replays[0].RunID, replays[len(replays)-1].RunID; first != 1000+runs-hub.ReplayMax || last != 1000+runs-1 {
		t.Errorf("replayed runs %d to %d, want %d to %d", first, last, 1000+runs-hub.ReplayMax, 1000+runs-1)
	}
	for i := 1; i < len(replays); i++ {
		if replays[i].RunID != replays[i-1].RunID+1 {
			t.Fatalf("replay %d is run %d after run %d, want oldest first", i, replays[i].RunID, replays[i-1].RunID)
		}
	}
}
