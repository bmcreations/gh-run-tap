package main

import (
	"strings"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

// poll applies the fixture run, as a poll of its own GET returns it, with
// the given status, updated a minute before the test clock.
func poll(t *testing.T, h *hub.Hub, status string) hub.PollResult {
	t.Helper()
	raw := testkit.RESTRun(t, testkit.Fixture(t, "completed.payload.json"), func(r map[string]any) {
		r["status"] = status
		if status != "completed" {
			r["conclusion"] = nil
		}
		r["updated_at"] = testkit.Now.Add(-time.Minute).Format(time.RFC3339)
	})
	e, err := event.FromRun(testkit.Repo, raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	return h.ApplyPolled([]*event.Event{e}, hub.Found{})
}

// B31, CLI part: a completed found only by polling resolves wait, reaches
// a stream and a t3 --dry-run like a webhook would, and the webhook that
// arrives later is not delivered again.
func TestPolledCompletedCLI(t *testing.T) {
	old := waitSettle
	waitSettle = 100 * time.Millisecond
	t.Cleanup(func() { waitSettle = old })
	t3Fakes(t)

	path := sockPath(t)
	h, _ := testHub(t)
	serveHub(t, path, h)
	h.Ingest(fixture(t, "requested.payload.json", "g1", 0, nil))

	s := start(t, stream, streamArgs(path)...)
	t3 := start(t, t3With(map[string]string{"GH_RUN_TAP_T3_THREAD": fakeThread}), t3Args(path, "--dry-run", "--all-states")...)
	subsAre(t, h, 2)
	s.lines(t, 1)
	t3.lines(t, 3)

	if r := poll(t, h, "completed"); r.Recovered != 1 {
		t.Fatalf("poll result %+v", r)
	}
	if got := s.lines(t, 2)[1]; got != "run test completed/success "+runURL {
		t.Errorf("stream line %q", got)
	}
	if got := t3.lines(t, 6); !strings.Contains(got[4], "completed/success") {
		t.Errorf("t3 lines %q", got)
	}

	code, out, _ := runNow(t, waitCmd, waitArgs(path)...)
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	if code != exitOK || len(lines) != 2 || !strings.HasPrefix(lines[0], "run test completed/success") ||
		!strings.HasPrefix(lines[1], "wait matched reason=settled runs=1 pending=0 red=0 ") {
		t.Fatalf("wait: exit %d, stdout %q", code, out)
	}

	// The webhook GitHub delivers late is superseded: no line anywhere.
	if v, n := h.Ingest(fixture(t, "completed.payload.json", "g2", 0, nil)); n != 0 {
		t.Errorf("late webhook: verdict %v reached %d connections", v, n)
	}
	time.Sleep(200 * time.Millisecond)
	if got := s.out.lines(); len(got) != 2 {
		t.Errorf("stream after the late webhook: %q", got)
	}
	clean(t, t3.out.String()+t3.err.String())
}
