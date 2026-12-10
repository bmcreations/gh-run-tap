package mcpchannel_test

import (
	"encoding/json"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"

	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

// startWait sends a wait call and returns its request id without reading
// the reply.
func (p *peer) startWait(args map[string]any) int64 {
	p.t.Helper()
	p.nextID++
	p.send(p.nextID, "tools/call", map[string]any{"name": "wait", "arguments": args})
	return p.nextID
}

func (p *peer) result(id int64) toolResult {
	p.t.Helper()
	var r toolResult
	if err := json.Unmarshal(p.response(id).Result, &r); err != nil {
		p.t.Fatal(err)
	}
	return r
}

func subsAtLeast(t *testing.T, h *hub.Hub, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for h.Status().Subscriptions != n {
		if time.Now().After(deadline) {
			t.Fatalf("daemon subscriptions = %d, want %d", h.Status().Subscriptions, n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func shaWait(extra map[string]any) map[string]any {
	a := map[string]any{"repo": testkit.Repo, "sha": testkit.SHA, "until": "change", "timeout_seconds": 30}
	for k, v := range extra {
		a[k] = v
	}
	return a
}

func keys(m map[string]any) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// A6: the listed input schema is the spec §5.2 one, and a result carries
// every output field.
func TestWaitToolSchema(t *testing.T) {
	path := filepath.Join(testkit.SocketDir(t), "tap.sock")
	_, h := startDaemon(t, path)
	h.Ingest(fixtureEvent(t, testkit.Fixture(t, "completed.payload.json"), "g1"))
	p := startAdapter(t, path)
	p.initialize("2025-11-25")
	p.nextID++
	p.send(p.nextID, "tools/list", map[string]any{})
	var list struct {
		Tools []struct {
			Name         string         `json:"name"`
			InputSchema  map[string]any `json:"inputSchema"`
			OutputSchema map[string]any `json:"outputSchema"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(p.response(p.nextID).Result, &list); err != nil {
		t.Fatal(err)
	}
	var in, out map[string]any
	for _, tl := range list.Tools {
		if tl.Name == "wait" {
			in, out = tl.InputSchema, tl.OutputSchema
		}
	}
	if in == nil {
		t.Fatal("wait is not listed")
	}
	if in["type"] != "object" || in["additionalProperties"] != false || !reflect.DeepEqual(in["required"], []any{"repo"}) {
		t.Errorf("input schema = %v", in)
	}
	props := in["properties"].(map[string]any)
	if got := keys(props); !reflect.DeepEqual(got, []string{"after", "pr", "repo", "sha", "timeout_seconds", "until", "workflow"}) {
		t.Errorf("input properties = %v", got)
	}
	until := props["until"].(map[string]any)
	if !reflect.DeepEqual(until["enum"], []any{"settled", "completed", "change"}) || until["default"] != "settled" {
		t.Errorf("until = %v", until)
	}
	ts := props["timeout_seconds"].(map[string]any)
	if ts["minimum"] != float64(1) || ts["maximum"] != float64(3600) || ts["default"] != float64(55) {
		t.Errorf("timeout_seconds = %v", ts)
	}
	if props["after"].(map[string]any)["maxLength"] != float64(2048) || props["pr"].(map[string]any)["minimum"] != float64(1) {
		t.Errorf("after/pr = %v %v", props["after"], props["pr"])
	}
	want := []string{"changed", "cursor", "daemon", "gap", "next", "note", "outcome", "pending", "reason", "red", "replay", "runs", "runs_omitted", "stuck", "waited_seconds"}
	if out == nil || !reflect.DeepEqual(keys(out["properties"].(map[string]any)), want) {
		t.Errorf("output schema = %v", out)
	}

	r, _ := p.call("wait", shaWait(nil))
	if r.IsError || r.Structured["outcome"] != "matched" || r.Structured["reason"] != "change" || r.Structured["replay"] != true {
		t.Fatalf("wait = %+v", r)
	}
	for _, k := range []string{"changed", "runs", "runs_omitted", "pending", "red", "gap", "daemon", "waited_seconds", "cursor", "next"} {
		if _, ok := r.Structured[k]; !ok {
			t.Errorf("result lacks %s: %v", k, keys(r.Structured))
		}
	}
	run := r.Structured["runs"].([]any)[0].(map[string]any)
	if _, ok := run["title"]; ok {
		t.Error("a run state carries title")
	}
	// A wait-only call sends no channel message and no canary.
	p.none()
}

// go-sdk v1.8.0 concurrency: a list call sent while a wait blocks is
// answered first, and the wait's private subscription is not in it.
func TestListDuringWait(t *testing.T) {
	path := filepath.Join(testkit.SocketDir(t), "tap.sock")
	_, h := startDaemon(t, path)
	p := startAdapter(t, path)
	p.initialize("2025-11-25")
	wid := p.startWait(shaWait(nil))
	subsAtLeast(t, h, 1)

	start := time.Now()
	l, _ := p.call("list", map[string]any{})
	if subs := l.Structured["subscriptions"].([]any); len(subs) != 0 {
		t.Errorf("list shows the wait's subscription: %v", subs)
	}
	t.Logf("list answered in %v while a wait blocked", time.Since(start))

	h.Ingest(fixtureEvent(t, testkit.Fixture(t, "requested.payload.json"), "g1"))
	if r := p.result(wid); r.Structured["outcome"] != "matched" {
		t.Fatalf("wait = %+v", r)
	}
	p.none()
	subsAtLeast(t, h, 0)
}

func TestFifthWaitRefused(t *testing.T) {
	path := filepath.Join(testkit.SocketDir(t), "tap.sock")
	_, h := startDaemon(t, path)
	p := startAdapter(t, path)
	p.initialize("2025-11-25")
	var ids []int64
	for i := 0; i < 4; i++ {
		ids = append(ids, p.startWait(shaWait(nil)))
	}
	subsAtLeast(t, h, 4)
	r, _ := p.call("wait", shaWait(nil))
	if !r.IsError || !strings.Contains(r.Content[0].Text, "at most 4") {
		t.Fatalf("fifth wait = %+v", r)
	}
	h.Ingest(fixtureEvent(t, testkit.Fixture(t, "requested.payload.json"), "g1"))
	got := map[int64]bool{}
	for range ids {
		m := p.next()
		resp, ok := m.(*jsonrpc.Response)
		if !ok {
			t.Fatalf("want a response, got %T", m)
		}
		got[idOf(resp)] = true
	}
	if len(got) != 4 {
		t.Errorf("responses = %v", got)
	}
	subsAtLeast(t, h, 0)
}

// go-sdk v1.8.0 cancellation: notifications/cancelled ends the handler's
// context, so the wait's subscription is gone long before its timeout.
func TestWaitCancelledNotification(t *testing.T) {
	path := filepath.Join(testkit.SocketDir(t), "tap.sock")
	_, h := startDaemon(t, path)
	p := startAdapter(t, path)
	p.initialize("2025-11-25")
	wid := p.startWait(shaWait(map[string]any{"timeout_seconds": 600}))
	subsAtLeast(t, h, 1)
	p.send(0, "notifications/cancelled", map[string]any{"requestId": wid, "reason": "test"})
	subsAtLeast(t, h, 0)

	// go-sdk v1.8.0 still writes the handler's reply to a cancelled
	// request; it carries outcome cancelled.
	if r := p.result(wid); r.IsError || r.Structured["outcome"] != "cancelled" {
		t.Fatalf("reply to the cancelled wait = %+v", r)
	}
	// The session and its connection still work after the cancel.
	if l, _ := p.call("list", map[string]any{}); l.IsError {
		t.Fatalf("list after cancel = %+v", l)
	}
	p.none()
}

// An event that matches both a subscribe subscription and a wait is pushed
// once, for the subscription, and ends the wait.
func TestWaitBesideSubscribe(t *testing.T) {
	path := filepath.Join(testkit.SocketDir(t), "tap.sock")
	_, h := startDaemon(t, path)
	p := startAdapter(t, path)
	p.initialize("2025-11-25")
	p.call("subscribe", map[string]any{"repo": testkit.Repo, "sha": testkit.SHA})
	p.channel() // canary
	wid := p.startWait(shaWait(nil))
	subsAtLeast(t, h, 2)
	h.Ingest(fixtureEvent(t, testkit.Fixture(t, "requested.payload.json"), "g1"))
	var runs, resps int
	for i := 0; i < 2; i++ {
		switch m := p.next().(type) {
		case *jsonrpc.Request:
			var c channelMsg
			json.Unmarshal(m.Params, &c)
			if c.Meta["kind"] != "run" || c.Meta["sub_id"] != "s1" {
				t.Errorf("channel = %+v", c)
			}
			runs++
		case *jsonrpc.Response:
			if idOf(m) != wid {
				t.Errorf("response id %v", m.ID.Raw())
			}
			resps++
		}
	}
	if runs != 1 || resps != 1 {
		t.Errorf("runs %d, responses %d", runs, resps)
	}
	p.none()
}

func TestWaitErrors(t *testing.T) {
	path := filepath.Join(testkit.SocketDir(t), "tap.sock")
	p := startAdapter(t, path)
	p.initialize("2025-11-25")
	if r, _ := p.call("wait", shaWait(nil)); !r.IsError || !strings.Contains(r.Content[0].Text, "gh-run-tap serve") {
		t.Errorf("wait without a daemon = %+v", r)
	}
	_, h := startDaemon(t, path)
	for name, args := range map[string]map[string]any{
		"two keys":   shaWait(map[string]any{"pr": 3}),
		"bad cursor": shaWait(map[string]any{"after": "v1.!!"}),
		"bad until":  shaWait(map[string]any{"until": "forever"}),
	} {
		if r, _ := p.call("wait", args); !r.IsError {
			t.Errorf("%s: wait = %+v", name, r)
		}
	}
	if n := h.Status().Subscriptions; n != 0 {
		t.Errorf("subscriptions = %d", n)
	}
}

func idOf(r *jsonrpc.Response) int64 {
	switch v := r.ID.Raw().(type) {
	case int64:
		return v
	case float64:
		return int64(v)
	}
	return -1
}
