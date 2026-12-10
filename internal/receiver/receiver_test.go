package receiver_test

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/receiver"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

func TestMain(m *testing.M) { os.Exit(testkit.Main(m)) }

const host = "127.0.0.1:18470"

type sink struct {
	mu  sync.Mutex
	got []*event.Event
}

func (s *sink) Deliver(e *event.Event) { s.mu.Lock(); s.got = append(s.got, e); s.mu.Unlock() }
func (s *sink) Expire(string)          {}
func (s *sink) Close()                 {}
func (s *sink) n() int                 { s.mu.Lock(); defer s.mu.Unlock(); return len(s.got) }

// setup returns a handler with one subscriber that matches every fixture.
func setup(t *testing.T) (*receiver.Handler, *hub.Hub, *sink) {
	t.Helper()
	h := hub.New(testkit.Clock(testkit.Now))
	s := &sink{}
	if _, _, err := h.Subscribe(s, hub.SubRequest{Repo: testkit.Repo, SHA: testkit.SHA}); err != nil {
		t.Fatal(err)
	}
	return receiver.NewHandler(testkit.Secret, []string{host, "localhost:18470"}, h, testkit.Logger()), h, s
}

type req struct {
	method, path, host, event, guid, sig string
	origin                               *string
	body                                 []byte
	headers                              map[string]string
}

func (r req) do(t *testing.T, h http.Handler) int {
	t.Helper()
	if r.method == "" {
		r.method = http.MethodPost
	}
	if r.path == "" {
		r.path = "/webhook"
	}
	if r.host == "" {
		r.host = host
	}
	if r.event == "" {
		r.event = "workflow_run"
	}
	if r.guid == "" {
		r.guid = "d5f0d8a0-0000-11eb-8000-000000000001"
	}
	if r.sig == "" {
		r.sig = testkit.Sign(testkit.Secret, r.body)
	}
	hr := httptest.NewRequest(r.method, r.path, bytes.NewReader(r.body))
	hr.Host = r.host
	hr.Header.Set("X-GitHub-Event", r.event)
	hr.Header.Set("X-GitHub-Delivery", r.guid)
	hr.Header.Set("X-Hub-Signature-256", r.sig)
	if r.origin != nil {
		hr.Header.Set("Origin", *r.origin)
	}
	for k, v := range r.headers {
		hr.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, hr)
	return w.Code
}

// Check 1: GitHub's published test vector.
func TestVerifyVector(t *testing.T) {
	secret := []byte("It's a Secret to Everybody")
	body := []byte("Hello, World!")
	sig := "sha256=757107ea0eb2509fc211221cce984b8a37570b6d7586c22c46f4379c8b043e17"
	if !receiver.Verify(secret, body, sig) {
		t.Fatal("vector does not verify")
	}
	if receiver.Verify(secret, []byte("Hello, World?"), sig) {
		t.Error("changed body verifies")
	}
	if receiver.Verify(secret, body, sig[:len(sig)-1]+"f") {
		t.Error("changed signature verifies")
	}
	for _, bad := range []string{"", "757107ea", "sha1=757107ea0eb2509fc211221cce984b8a37570b6d7586c22c46f4379c8b043e17", "sha256=zz"} {
		if receiver.Verify(secret, body, bad) {
			t.Errorf("%q verifies", bad)
		}
	}
}

// Check 1 through the handler: one changed byte of body or signature, or no
// signature, gives 401 and no subscriber output.
func TestSignatureRejected(t *testing.T) {
	h, hb, s := setup(t)
	body := testkit.Fixture(t, "completed.payload.json")
	sig := testkit.Sign(testkit.Secret, body)

	tampered := bytes.Clone(body)
	tampered[len(tampered)/2] ^= 0x01
	badSig := []byte(sig)
	badSig[len(badSig)-1] ^= 0x01

	cases := map[string]req{
		"body byte":      {body: tampered, sig: sig},
		"signature byte": {body: body, sig: string(badSig)},
		"missing":        {body: body, sig: "-"},
		"other secret":   {body: body, sig: testkit.Sign("another-synthetic-secret-0123456789", body)},
	}
	for name, r := range cases {
		if r.sig == "-" {
			r.sig = ""
			hr := httptest.NewRequest(http.MethodPost, "/webhook", bytes.NewReader(body))
			hr.Host = host
			hr.Header.Set("X-GitHub-Event", "workflow_run")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, hr)
			if w.Code != http.StatusUnauthorized {
				t.Errorf("%s: %d", name, w.Code)
			}
			continue
		}
		if code := r.do(t, h); code != http.StatusUnauthorized {
			t.Errorf("%s: %d, want 401", name, code)
		}
	}
	if s.n() != 0 {
		t.Fatalf("subscriber got %d events", s.n())
	}
	if got := hb.Status().Rejections["signature"]; got != 4 {
		t.Errorf("signature counter = %d", got)
	}
	if code := (req{body: body}).do(t, h); code != http.StatusAccepted || s.n() != 1 {
		t.Fatalf("valid delivery: %d, %d events", code, s.n())
	}
}

// Check 2 and the order of section 4.2.
func TestRequestChecks(t *testing.T) {
	h, hb, s := setup(t)
	body := testkit.Fixture(t, "completed.payload.json")
	empty := ""
	page := "https://example.com"
	cases := []struct {
		name    string
		r       req
		code    int
		counter string
	}{
		{"origin with valid signature", req{body: body, origin: &page}, 403, "origin"},
		{"empty origin header", req{body: body, origin: &empty}, 403, "origin"},
		{"host outside allowlist", req{body: body, host: "evil.example"}, 403, "host"},
		{"host other port", req{body: body, host: "127.0.0.1:9999"}, 403, "host"},
		{"GET", req{method: http.MethodGet, body: body}, 405, "method"},
		{"PUT", req{method: http.MethodPut, body: body}, 405, "method"},
		{"other path", req{path: "/", body: body}, 404, "not_found"},
		{"path before method", req{path: "/x", method: http.MethodGet}, 404, "not_found"},
		{"method before host", req{method: http.MethodGet, host: "evil.example"}, 405, "method"},
		{"host before signature", req{host: "evil.example", body: body, sig: "sha256=00"}, 403, "host"},
		{"origin before signature", req{origin: &page, body: body, sig: "sha256=00"}, 403, "origin"},
		{"localhost allowed", req{host: "LOCALHOST:18470", event: "check_run", body: []byte(`{}`)}, 204, "other_event"},
	}
	for _, c := range cases {
		before := hb.Status().Rejections[c.counter]
		if code := c.r.do(t, h); code != c.code {
			t.Errorf("%s: %d, want %d", c.name, code, c.code)
		}
		if after := hb.Status().Rejections[c.counter]; after != before+1 {
			t.Errorf("%s: counter %s went %d -> %d", c.name, c.counter, before, after)
		}
	}
	if s.n() != 0 {
		t.Fatalf("subscriber got %d events", s.n())
	}
}

func TestMethodSetsAllow(t *testing.T) {
	h, _, _ := setup(t)
	hr := httptest.NewRequest(http.MethodGet, "/webhook", nil)
	hr.Host = host
	w := httptest.NewRecorder()
	h.ServeHTTP(w, hr)
	if w.Code != 405 || w.Header().Get("Allow") != "POST" {
		t.Fatalf("%d Allow=%q", w.Code, w.Header().Get("Allow"))
	}
}

// Check 8: ping gets 200, sets last_ping_at and reaches no subscriber.
func TestPing(t *testing.T) {
	h, hb, s := setup(t)
	if hb.Status().LastPingAt != nil {
		t.Fatal("last_ping_at set before any ping")
	}
	body := []byte(`{"zen":"Keep it logically awesome.","hook_id":1}`)
	if code := (req{event: "ping", body: body}).do(t, h); code != http.StatusOK {
		t.Fatalf("ping: %d", code)
	}
	st := hb.Status()
	if st.LastPingAt == nil || !st.LastPingAt.Equal(testkit.Now) {
		t.Fatalf("last_ping_at = %v", st.LastPingAt)
	}
	if st.LastDeliveryAt == nil {
		t.Error("last_delivery_at not set by a verified ping")
	}
	if s.n() != 0 {
		t.Fatalf("ping reached a subscriber")
	}
	// An unsigned ping changes nothing.
	hb2 := hub.New(testkit.Clock(testkit.Now))
	h2 := receiver.NewHandler(testkit.Secret, []string{host}, hb2, testkit.Logger())
	if code := (req{event: "ping", body: body, sig: "sha256=00"}).do(t, h2); code != 401 || hb2.Status().LastPingAt != nil {
		t.Fatalf("unsigned ping: %d, %v", code, hb2.Status().LastPingAt)
	}
}

// B17: last_ping_hook_id is the hook_id of the body of a signed ping. An
// unsigned ping leaves it alone, and a signed ping without a hook_id
// clears it, so a new last_ping_at never pairs with an old id.
func TestPingHookID(t *testing.T) {
	h, hb, _ := setup(t)
	if hb.Status().LastPingHookID != nil {
		t.Fatal("last_ping_hook_id set before any ping")
	}
	signed := []byte(`{"zen":"Design for failure.","hook_id":4242,"hook":{"id":4242}}`)
	if code := (req{event: "ping", body: signed}).do(t, h); code != http.StatusOK {
		t.Fatalf("ping: %d", code)
	}
	if id := hb.Status().LastPingHookID; id == nil || *id != 4242 {
		t.Fatalf("last_ping_hook_id = %v, want 4242", id)
	}
	// An unsigned ping naming another hook changes nothing, and neither
	// does the X-GitHub-Hook-ID header, which the HMAC does not cover.
	forged := []byte(`{"hook_id":7}`)
	if code := (req{event: "ping", body: forged, sig: "sha256=00"}).do(t, h); code != 401 {
		t.Fatalf("unsigned ping: %d", code)
	}
	if id := hb.Status().LastPingHookID; id == nil || *id != 4242 {
		t.Fatalf("after an unsigned ping last_ping_hook_id = %v, want 4242", id)
	}
	if code := (req{event: "ping", body: []byte(`{"zen":"x"}`), headers: map[string]string{"X-GitHub-Hook-ID": "7"}}).do(t, h); code != http.StatusOK {
		t.Fatalf("ping without hook_id: %d", code)
	}
	if id := hb.Status().LastPingHookID; id != nil {
		t.Fatalf("a signed ping without hook_id left last_ping_hook_id = %d", *id)
	}
}

func TestEventOutcomes(t *testing.T) {
	h, hb, s := setup(t)
	cases := []struct {
		name    string
		r       req
		code    int
		counter string
	}{
		{"other event", req{event: "push", body: []byte(`{"ref":"x"}`)}, 204, "other_event"},
		{"verified non-JSON", req{body: []byte("not json")}, 400, "bad_json"},
		{"invalid payload", req{body: []byte(`{"action":"completed"}`)}, 202, "invalid_payload"},
		{"bad delivery id", req{guid: "<script>", body: testkit.Fixture(t, "completed.payload.json")}, 202, "invalid_payload"},
		// B39: the poll path's delivery ids are reserved.
		{"poll delivery id", req{guid: "poll-30433642-1-3", body: testkit.Fixture(t, "completed.payload.json")}, 202, "invalid_payload"},
	}
	for _, c := range cases {
		before := hb.Status().Rejections[c.counter]
		if code := c.r.do(t, h); code != c.code {
			t.Errorf("%s: %d, want %d", c.name, code, c.code)
		}
		if hb.Status().Rejections[c.counter] != before+1 {
			t.Errorf("%s: counter %s not incremented", c.name, c.counter)
		}
	}
	if s.n() != 0 {
		t.Fatalf("subscriber got %d events", s.n())
	}
}

// Check 3: a body one byte over the cap gets 413, and the octokit fixtures
// sit far below it.
func TestBodyCap(t *testing.T) {
	for _, f := range testkit.Fixtures {
		n := len(testkit.Fixture(t, f))
		t.Logf("fixture %s: %d bytes, cap %d bytes (%.1f%%)", f, n, receiver.MaxBody, 100*float64(n)/receiver.MaxBody)
		if n > receiver.MaxBody/10 {
			t.Errorf("fixture %s is within 10x of the cap: a finding", f)
		}
	}
	h, hb, _ := setup(t)
	over := bytes.Repeat([]byte("a"), receiver.MaxBody+1)
	if code := (req{body: over}).do(t, h); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("cap+1: %d", code)
	}
	if hb.Status().Rejections["too_large"] != 1 {
		t.Error("too_large counter not incremented")
	}
	// Exactly the cap is read and reaches the signature check.
	at := bytes.Repeat([]byte("a"), receiver.MaxBody)
	if code := (req{body: at, sig: "sha256=00"}).do(t, h); code != http.StatusUnauthorized {
		t.Fatalf("cap: %d, want 401", code)
	}
}

func startServer(t *testing.T) (string, *hub.Hub) {
	t.Helper()
	ln, err := receiver.Listen(0)
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().(*net.TCPAddr)
	// Check 2 / 4.2 step 1: the listener is on 127.0.0.1 only.
	if !addr.IP.Equal(net.IPv4(127, 0, 0, 1)) {
		t.Fatalf("listening on %s", addr)
	}
	hb := hub.New(testkit.Clock(testkit.Now))
	srv := receiver.NewServer(receiver.NewHandler(testkit.Secret, []string{ln.Addr().String()}, hb, testkit.Logger()), testkit.Logger())
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	return ln.Addr().String(), hb
}

// Check 3 over a real connection: a chunked body with no Content-Length is
// cut at the cap. A Content-Length that understates the body needs no case
// here: net/http reads only that many bytes as the body.
func TestBodyCapOverHTTP(t *testing.T) {
	addr, _ := startServer(t)
	over := bytes.Repeat([]byte("a"), receiver.MaxBody+1)

	hr, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/webhook", io.MultiReader(bytes.NewReader(over)))
	hr.ContentLength = -1 // chunked
	hr.Header.Set("X-Hub-Signature-256", testkit.Sign(testkit.Secret, over))
	resp, err := http.DefaultClient.Do(hr)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("chunked cap+1: %d", resp.StatusCode)
	}
}

func TestServerTimeoutsAndCaps(t *testing.T) {
	s := receiver.NewServer(http.NotFoundHandler(), testkit.Logger())
	if s.ReadTimeout != 10*time.Second || s.ReadHeaderTimeout != 10*time.Second || s.IdleTimeout != 60*time.Second {
		t.Errorf("timeouts = %v %v %v", s.ReadTimeout, s.ReadHeaderTimeout, s.IdleTimeout)
	}
	if s.MaxHeaderBytes != 64<<10 {
		t.Errorf("header cap = %d", s.MaxHeaderBytes)
	}
	if receiver.WriteTimeout != 5*time.Second || receiver.MaxConcurrent != 8 {
		t.Errorf("write timeout %v, concurrency %d", receiver.WriteTimeout, receiver.MaxConcurrent)
	}
}

// Section 9: at most 8 requests are handled at once; a further request
// waits for a slot.
func TestConcurrencyCap(t *testing.T) {
	addr, _ := startServer(t)
	held := make([]net.Conn, receiver.MaxConcurrent)
	for i := range held {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		// Start a request and stall in the headers.
		fmt.Fprintf(c, "POST /webhook HTTP/1.1\r\nHost: %s\r\n", addr)
		held[i] = c
	}
	// Give the server time to accept all eight.
	time.Sleep(200 * time.Millisecond)

	ninth, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer ninth.Close()
	fmt.Fprintf(ninth, "GET /webhook HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n", addr)
	ninth.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	if _, err := bufio.NewReader(ninth).ReadString('\n'); err == nil {
		t.Fatal("ninth request answered while eight were in flight")
	}

	held[0].Close()
	ninth.SetReadDeadline(time.Now().Add(5 * time.Second))
	line, err := bufio.NewReader(ninth).ReadString('\n')
	if err != nil || !strings.Contains(line, "405") {
		t.Fatalf("after a slot freed: %q %v", line, err)
	}
}
