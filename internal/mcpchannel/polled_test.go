package mcpchannel_test

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

// B31, MCP part: a completed found only by polling reaches the session as
// a channel notification like a webhook's, and the late webhook does not
// notify again.
func TestPolledCompletedOnChannel(t *testing.T) {
	path := filepath.Join(testkit.SocketDir(t), "tap.sock")
	_, h := startDaemon(t, path)
	h.Ingest(fixtureEvent(t, testkit.Fixture(t, "requested.payload.json"), "g1"))
	p := startAdapter(t, path)
	p.initialize("2025-11-25")
	p.call("subscribe", map[string]any{"repo": testkit.Repo, "sha": testkit.SHA})
	if c := p.channel(); c.Meta["kind"] != "canary" {
		t.Fatalf("want the canary, got %+v", c)
	}

	raw := testkit.RESTRun(t, testkit.Fixture(t, "completed.payload.json"), func(r map[string]any) {
		r["updated_at"] = testkit.Now.Add(-time.Minute).Format(time.RFC3339)
	})
	e, err := event.FromRun(testkit.Repo, raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	if r := h.ApplyPolled([]*event.Event{e}, hub.Found{}); r.Recovered != 1 {
		t.Fatalf("poll result %+v", r)
	}
	c := p.channel()
	if c.Meta["kind"] != "run" || c.Meta["action"] != "completed" || c.Meta["conclusion"] != "success" {
		t.Errorf("meta = %v", c.Meta)
	}
	if c.Content != "test completed/success "+testkit.RunURL {
		t.Errorf("content = %q", c.Content)
	}

	h.Ingest(fixtureEvent(t, testkit.Fixture(t, "completed.payload.json"), "g2"))
	p.none()
}

// B37: a stuck notice reaches the session as a run notification with
// stuck_s and polled_at in meta, and the line says (stuck <age>).
func TestStuckOnChannel(t *testing.T) {
	path := filepath.Join(testkit.SocketDir(t), "tap.sock")
	_, h := startDaemon(t, path)
	h.Ingest(fixtureEvent(t, testkit.Fixture(t, "requested.payload.json"), "g1"))
	p := startAdapter(t, path)
	p.initialize("2025-11-25")
	p.call("subscribe", map[string]any{"repo": testkit.Repo, "sha": testkit.SHA})
	if c := p.channel(); c.Meta["kind"] != "canary" {
		t.Fatalf("want the canary, got %+v", c)
	}

	raw := testkit.RESTRun(t, testkit.Fixture(t, "completed.payload.json"), func(r map[string]any) {
		r["status"] = "queued"
		r["conclusion"] = nil
		r["updated_at"] = testkit.Now.Add(-20 * time.Minute).Format(time.RFC3339)
	})
	e, err := event.FromRun(testkit.Repo, raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	h.ApplyPolled([]*event.Event{e}, hub.Found{})
	if res := h.FireStuck(time.Time{}); res.Fired != 1 {
		t.Fatalf("FireStuck = %+v", res)
	}
	c := p.channel()
	if c.Meta["kind"] != "run" || c.Meta["action"] != "requested" || c.Meta["stuck_s"] != "1200" ||
		c.Meta["polled_at"] != "2020-10-05T16:40:00Z" || c.Meta["replay"] != "" {
		t.Errorf("meta = %v", c.Meta)
	}
	if c.Content != "test requested (stuck 20m) "+testkit.RunURL {
		t.Errorf("content = %q", c.Content)
	}
	p.none()
}
