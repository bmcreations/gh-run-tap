package main

import (
	"encoding/json"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/tapclient"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

// stick moves the clock 20 minutes on, then a poll finds the fixture run
// queued since a minute before the start, and the end of the reconcile
// cycle fires the notice: stuck for 21 minutes.
func stick(t *testing.T, h *hub.Hub, clk *tclock) {
	t.Helper()
	clk.add(20 * time.Minute)
	poll(t, h, "queued")
	if res := h.FireStuck(time.Time{}); res.Fired+res.Unwatched != 1 {
		t.Fatalf("FireStuck = %+v", res)
	}
}

// B37: the stuck line in text, live and in a late stream's replay, then
// the transition that follows.
func TestStreamStuckText(t *testing.T) {
	path := sockPath(t)
	h, clk := testHub(t)
	serveHub(t, path, h)
	h.Ingest(fixture(t, "requested.payload.json", "g1", 0, nil))

	c := start(t, stream, streamArgs(path)...)
	subsAre(t, h, 1)
	c.lines(t, 1)
	stick(t, h, clk)
	c.lines(t, 2)
	late := start(t, stream, streamArgs(path)...)
	subsAre(t, h, 2)
	late.lines(t, 1)
	h.Ingest(fixture(t, "completed.payload.json", "g2", 0, nil))
	c.lines(t, 3)
	late.lines(t, 2)

	want := []string{
		"run test requested (replay, 6m old) " + runURL,
		"run test requested (stuck 21m) " + runURL,
		"run test completed/success " + runURL,
	}
	if got := c.out.lines(); !reflect.DeepEqual(got, want) {
		t.Errorf("stdout:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	wantLate := []string{
		"run test requested (stuck 21m) (replay, 26m old) " + runURL,
		"run test completed/success " + runURL,
	}
	if got := late.out.lines(); !reflect.DeepEqual(got, wantLate) {
		t.Errorf("late stdout:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(wantLate, "\n"))
	}
	clean(t, c.out.String()+c.err.String()+late.out.String())
}

// B37: the stuck object in NDJSON carries stuck_s and polled_at beside
// the RunState fields; other run objects do not.
func TestStreamStuckJSON(t *testing.T) {
	path := sockPath(t)
	h, clk := testHub(t)
	serveHub(t, path, h)
	h.Ingest(fixture(t, "requested.payload.json", "g1", 0, nil))

	c := start(t, stream, streamArgs(path, "--json")...)
	subsAre(t, h, 1)
	c.lines(t, 1)
	stick(t, h, clk)
	lines := c.lines(t, 2)
	if strings.Contains(lines[0], "stuck_s") || strings.Contains(lines[0], "polled_at") {
		t.Errorf("replay object %s", lines[0])
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(lines[1]), &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"type": "run", "line": "test requested (stuck 21m) " + runURL, "repo": testkit.Repo,
		"run_id": float64(289782451), "attempt": float64(1), "workflow": "test", "action": "requested",
		"conclusion": nil, "status": "queued", "sha": testkit.SHA, "branch": "master",
		"updated_at": "2020-10-05T16:33:24Z", "age": "26m", "url": runURL, "replay": false,
		"stuck_s": float64(21 * 60), "polled_at": "2020-10-05T17:00:00Z",
	}
	if !reflect.DeepEqual(got, want) {
		keys := make([]string, 0, len(got))
		for k := range got {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		t.Errorf("stuck object %s\nkeys %v", lines[1], keys)
	}
}

// B37: --only-final drops a stuck notice like the state it repeats.
func TestStreamStuckOnlyFinal(t *testing.T) {
	path := sockPath(t)
	h, clk := testHub(t)
	serveHub(t, path, h)
	c := start(t, stream, streamArgs(path, "--only-final")...)
	subsAre(t, h, 1)
	h.Ingest(fixture(t, "requested.payload.json", "g1", 0, nil))
	stick(t, h, clk)
	h.Ingest(fixture(t, "completed.payload.json", "g2", 0, nil))
	c.lines(t, 1)
	time.Sleep(50 * time.Millisecond)
	if got := c.out.lines(); !reflect.DeepEqual(got, []string{"run test completed/success " + runURL}) {
		t.Errorf("stdout %q", got)
	}
}

// B37: wait over a stuck run times out with exit 4, prints no run line
// for the notice, and its JSON result counts the run in stuck and says so
// in next. The text summary is unchanged.
func TestWaitStuckCLI(t *testing.T) {
	old := waitSettle
	waitSettle = 100 * time.Millisecond
	t.Cleanup(func() { waitSettle = old })

	path := sockPath(t)
	h, clk := testHub(t)
	serveHub(t, path, h)
	h.Ingest(fixture(t, "requested.payload.json", "g1", 0, nil))
	code, out, _ := runNow(t, waitCmd, waitArgs(path, "--until", "change")...)
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	if code != exitOK || len(lines) != 2 {
		t.Fatalf("first wait: exit %d, stdout %q", code, out)
	}
	cur := cursorOf(t, lines[1])

	stick(t, h, clk)
	code, out, _ = runNow(t, waitCmd, waitArgs(path, "--until", "change", "--after", cur, "--timeout", "1s")...)
	if code != exitTimeout || !summaryRe.MatchString(strings.TrimSuffix(out, "\n")) ||
		!strings.HasPrefix(out, "wait timeout runs=1 pending=1 red=0 ") {
		t.Errorf("text: exit %d, stdout %q", code, out)
	}

	code, out, _ = runNow(t, waitCmd, waitArgs(path, "--until", "change", "--after", cur, "--timeout", "1s", "--json")...)
	var res tapclient.WaitResult
	if err := json.Unmarshal([]byte(out), &res); err != nil {
		t.Fatalf("json: %v in %q", err, out)
	}
	if code != exitTimeout || res.Stuck != 1 || res.Pending != 1 || len(res.Changed) != 0 || res.Runs[0].StuckS != 21*60 {
		t.Errorf("json: exit %d, result %+v", code, res)
	}
	if !strings.HasPrefix(res.Next, "1 run(s) not completed yet, 1 unchanged for over the stuck threshold; timeout means not yet, not failure.") {
		t.Errorf("next %q", res.Next)
	}
}
