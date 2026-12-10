package tapsock_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/tapsock"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

// slice3Event is a frozen copy of event.Event as slice 3 shipped it
// (commit 06ab229), plus the wire's type field. Do not add fields.
type slice3Event struct {
	Type       string    `json:"type"`
	Repo       string    `json:"repo"`
	RunID      int64     `json:"run_id"`
	Attempt    int64     `json:"attempt"`
	Action     string    `json:"action"`
	Conclusion *string   `json:"conclusion"`
	Status     string    `json:"status"`
	Trigger    string    `json:"event"`
	Workflow   string    `json:"workflow"`
	SHA        string    `json:"sha"`
	Branch     *string   `json:"branch"`
	Title      string    `json:"title"`
	PRs        []int64   `json:"prs"`
	URL        string    `json:"url"`
	UpdatedAt  time.Time `json:"updated_at"`
	Delivery   string    `json:"delivery"`
	Replay     bool      `json:"replay"`
	SubIDs     []string  `json:"sub_ids,omitempty"`
	Line       string    `json:"line"`
}

type stuckSink struct{ got []*event.Event }

func (s *stuckSink) Deliver(e *event.Event) { s.got = append(s.got, e) }
func (s *stuckSink) Expire(string)          {}
func (s *stuckSink) Close()                 {}

// B38: a stuck event line decodes into the slice 3 Event, which ignores
// stuck_s and polled_at and reads every field it knows unchanged.
func TestStuckLineDecodesAsSlice3(t *testing.T) {
	h := hub.New(testkit.Clock(testkit.Now))
	s := &stuckSink{}
	if _, _, err := h.Subscribe(s, hub.SubRequest{Repo: testkit.Repo, SHA: testkit.SHA}); err != nil {
		t.Fatal(err)
	}
	req, err := event.Normalize(testkit.Fixture(t, "requested.payload.json"), "g1")
	if err != nil {
		t.Fatal(err)
	}
	h.Ingest(req)
	raw := testkit.RESTRun(t, testkit.Fixture(t, "completed.payload.json"), func(r map[string]any) {
		r["status"] = "queued"
		r["conclusion"] = nil
		r["updated_at"] = testkit.Now.Add(-20 * time.Minute).Format(time.RFC3339)
	})
	polled, err := event.FromRun(testkit.Repo, raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	h.ApplyPolled([]*event.Event{polled}, hub.Found{})
	if res := h.FireStuck(time.Time{}); res.Fired != 1 || len(s.got) != 2 {
		t.Fatalf("FireStuck = %+v, delivered %d", res, len(s.got))
	}
	e := s.got[1]
	line, err := json.Marshal(tapsock.EventLine{Type: tapsock.TypeEvent, Event: e})
	if err != nil {
		t.Fatal(err)
	}
	for _, part := range []string{`"stuck_s":1200`, `"polled_at":"2020-10-05T16:40:00Z"`} {
		if !strings.Contains(string(line), part) {
			t.Errorf("line lacks %s: %s", part, line)
		}
	}

	var old slice3Event
	if err := json.Unmarshal(line, &old); err != nil {
		t.Fatal(err)
	}
	want := slice3Event{
		Type: tapsock.TypeEvent, Repo: e.Repo, RunID: e.RunID, Attempt: e.Attempt, Action: e.Action,
		Conclusion: e.Conclusion, Status: e.Status, Trigger: e.Trigger, Workflow: e.Workflow, SHA: e.SHA,
		Branch: e.Branch, Title: e.Title, PRs: e.PRs, URL: e.URL, UpdatedAt: e.UpdatedAt,
		Delivery: e.Delivery, Replay: e.Replay, SubIDs: e.SubIDs, Line: e.Line,
	}
	oldJSON, _ := json.Marshal(old)
	wantJSON, _ := json.Marshal(want)
	if string(oldJSON) != string(wantJSON) {
		t.Errorf("slice 3 decode\n got %s\nwant %s", oldJSON, wantJSON)
	}
	if old.Action != "requested" || !strings.Contains(old.Line, "(stuck 20m)") || old.Replay {
		t.Errorf("decoded %+v", old)
	}
}
