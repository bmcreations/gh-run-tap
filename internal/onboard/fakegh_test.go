package onboard

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/receiver"
	"github.com/bmcreations/gh-run-tap/internal/secret"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

// ghBin is where the fake gh lives on the test PATH.
const ghBin = "/usr/local/bin/gh"

// fakeHook is one hook on the fake GitHub, with the secret it signs with.
type fakeHook struct {
	ID     int64
	Active bool
	Events []string
	URL    string
	Secret string
	// ContentType is the config's content_type; empty is "json".
	ContentType string
}

// fakeGH models gh api against GitHub's hook endpoints. A ping is signed
// with the hook's secret and served to a real receiver.Handler, whose hub
// stands in for the daemon. Nothing leaves the process.
type fakeGH struct {
	f      *fakeSys
	hooks  map[string][]*fakeHook // keyed by "repos/o/n" or "orgs/o"
	nextID int64

	authFail bool
	// status forces a reply status for a method and path prefix, such as
	// "POST repos/a/b/hooks". The body is {"message": msg[key]}, plus
	// "errors": errs[key] when that is set.
	status map[string]int
	msg    map[string]string
	errs   map[string][]any
	// dropPings keeps pings from reaching the daemon.
	dropPings bool
	// pingHost overrides the Host header of a ping.
	pingHost string
	// pingDelay is how far a delivered ping moves the clock.
	pingDelay time.Duration

	hub *hub.Hub
}

func newFakeGH(f *fakeSys) *fakeGH {
	return &fakeGH{f: f, hooks: map[string][]*fakeHook{}, nextID: 1000, status: map[string]int{}, msg: map[string]string{}, errs: map[string][]any{}, pingDelay: 10 * time.Millisecond}
}

// add puts a hook on target and returns it.
func (g *fakeGH) add(target string, h fakeHook) *fakeHook {
	if h.ID == 0 {
		g.nextID++
		h.ID = g.nextID
	}
	p := &h
	g.hooks[target] = append(g.hooks[target], p)
	return p
}

func (g *fakeGH) find(target string, id int64) (int, *fakeHook) {
	for i, h := range g.hooks[target] {
		if h.ID == id {
			return i, h
		}
	}
	return -1, nil
}

// restart gives the daemon a fresh hub, as a real restart would.
func (g *fakeGH) restart() { g.hub = hub.New(func() time.Time { return g.f.h.now }) }

// include is gh api --include output. Like real gh, a status of 400 or
// more also exits 1 with "gh: <message> (HTTP NNN)" on stderr.
func include(status int, body any) sysexec.Result {
	b, _ := json.Marshal(body)
	res := sysexec.Result{Stdout: []byte(fmt.Sprintf("HTTP/2.0 %d %s\r\nContent-Type: application/json; charset=utf-8\r\nX-Github-Request-Id: ABCD\r\n\r\n%s", status, http.StatusText(status), b))}
	if status >= 400 {
		res.ExitCode = 1
		res.Stderr = []byte(fmt.Sprintf("gh: %s (HTTP %d)\n", http.StatusText(status), status))
	}
	return res
}

func (g *fakeGH) reply(c sysexec.Cmd) sysexec.Result {
	t := g.f.t
	a := c.Args
	for _, s := range []string{generated, testkit.Secret} {
		for _, x := range a {
			if strings.Contains(x, s) {
				t.Errorf("B3: secret in the argv of gh %q", a)
			}
		}
	}
	// A gh call sets no environment of its own, so sysexec.Exec gives it
	// os.Environ() through sysexec.Environ, which drops the secret
	// variable (TestRunDropsSecretFromInheritedEnv).
	if c.Env != nil {
		t.Errorf("gh %q runs with its own environment", a)
	}
	if strings.Join(a, " ") == "auth status --hostname github.com" {
		if g.authFail {
			return sysexec.Result{ExitCode: 1, Stderr: []byte("You are not logged into any GitHub hosts.")}
		}
		return sysexec.Result{Stderr: []byte("github.com\n  ✓ Logged in to github.com\n")}
	}
	if len(a) < 7 || a[0] != "api" || a[1] != "--hostname" || a[2] != "github.com" || a[3] != "--method" || a[5] != "--include" {
		t.Errorf("gh call outside the expected form: %q", a)
		return sysexec.Result{ExitCode: 1}
	}
	for _, x := range a {
		if x == "-f" || x == "-F" || x == "--field" || x == "--raw-field" {
			t.Errorf("gh call with a field flag: %q", a)
		}
	}
	method, path := a[4], a[6]
	stdin := len(a) == 9 && a[7] == "--input" && a[8] == "-"
	if len(a) != 7 && !stdin {
		t.Errorf("gh call with extra args: %q", a)
	}
	for k, st := range g.status {
		if strings.HasPrefix(method+" "+path, k) {
			body := map[string]any{"message": g.msg[k], "documentation_url": "https://docs.github.com/rest"}
			if e, ok := g.errs[k]; ok {
				body["errors"] = e
			}
			return include(st, body)
		}
	}
	u, err := url.Parse(path)
	if err != nil {
		t.Errorf("gh path %q: %v", path, err)
		return sysexec.Result{ExitCode: 1}
	}
	parts := strings.Split(u.Path, "/")
	var target string
	var rest []string
	switch {
	case len(parts) >= 4 && parts[0] == "repos" && parts[3] == "hooks":
		target, rest = strings.Join(parts[:3], "/"), parts[4:]
	case len(parts) >= 3 && parts[0] == "orgs" && parts[2] == "hooks":
		target, rest = strings.Join(parts[:2], "/"), parts[3:]
	default:
		t.Errorf("gh path %q is not a hooks path", path)
		return include(404, map[string]string{"message": "Not Found"})
	}
	switch {
	case method == "GET" && len(rest) == 0:
		if u.Query().Get("per_page") != "100" {
			t.Errorf("list without per_page=100: %s", path)
		}
		page, _ := strconv.Atoi(u.Query().Get("page"))
		hs := g.hooks[target]
		sort.Slice(hs, func(i, j int) bool { return hs[i].ID < hs[j].ID })
		out := []any{}
		for i := (page - 1) * 100; i >= 0 && i < len(hs) && i < page*100; i++ {
			out = append(out, g.view(hs[i]))
		}
		return include(200, out)
	case method == "POST" && len(rest) == 0:
		if !stdin {
			t.Errorf("create without --input -: %q", a)
		}
		var b struct {
			Name   string   `json:"name"`
			Active bool     `json:"active"`
			Events []string `json:"events"`
			Config struct {
				URL    string `json:"url"`
				Secret string `json:"secret"`
			} `json:"config"`
		}
		if err := json.Unmarshal(c.Stdin, &b); err != nil {
			t.Errorf("create body: %v", err)
			return include(400, map[string]string{"message": "Problems parsing JSON"})
		}
		// GitHub refuses a second hook on a URL an inactive hook already
		// holds. Which other cases it refuses is unchecked (M4).
		for _, old := range g.hooks[target] {
			if !old.Active && sameURL(old.URL, b.Config.URL) {
				return include(422, map[string]any{
					"message":           "Validation Failed",
					"errors":            []any{map[string]string{"resource": "Hook", "code": "custom", "message": "Hook already exists on this repository"}},
					"documentation_url": "https://docs.github.com/rest/repos/webhooks#create-a-repository-webhook",
				})
			}
		}
		h := g.add(target, fakeHook{Active: b.Active, Events: b.Events, URL: b.Config.URL, Secret: b.Config.Secret})
		return include(201, g.view(h))
	case len(rest) == 1 || (len(rest) == 2 && rest[1] == "pings"):
		id, err := strconv.ParseInt(rest[0], 10, 64)
		_, h := g.find(target, id)
		if err != nil || h == nil {
			return include(404, map[string]string{"message": "Not Found"})
		}
		switch {
		case method == "GET" && len(rest) == 1:
			return include(200, g.view(h))
		case method == "DELETE" && len(rest) == 1:
			i, _ := g.find(target, id)
			g.hooks[target] = append(g.hooks[target][:i], g.hooks[target][i+1:]...)
			return sysexec.Result{Stdout: []byte("HTTP/2.0 204 No Content\r\nX-Github-Request-Id: ABCD\r\n\r\n")}
		case method == "POST" && len(rest) == 2:
			g.ping(h)
			return sysexec.Result{Stdout: []byte("HTTP/2.0 204 No Content\r\nX-Github-Request-Id: ABCD\r\n\r\n")}
		}
	}
	t.Errorf("gh call not modelled: %q", a)
	return include(404, map[string]string{"message": "Not Found"})
}

// view is a hook as GitHub returns it: the secret masked.
func (g *fakeGH) view(h *fakeHook) map[string]any {
	ct := h.ContentType
	if ct == "" {
		ct = "json"
	}
	return map[string]any{
		"type": "Repository", "id": h.ID, "name": "web", "active": h.Active, "events": h.Events,
		"config": map[string]any{"url": h.URL, "content_type": ct, "insecure_ssl": "0", "secret": "********"},
	}
}

// ping delivers a signed ping to the daemon when it runs. It holds f.mu.
func (g *fakeGH) ping(h *fakeHook) {
	f := g.f
	if g.dropPings || !f.loaded || f.broken || g.hub == nil {
		return
	}
	daemonSecret := f.kcValue
	if f.h.env.GOOS != "darwin" || !f.kcPresent {
		v, err := (secret.File{Path: f.h.secretPath(), UID: f.h.env.UID}).Lookup()
		if err != nil {
			return
		}
		daemonSecret = v
	}
	st, _, err := readState(f.h.env.statePath(), f.h.env.UID)
	if err != nil {
		f.t.Errorf("ping: %v", err)
		return
	}
	hosts := append([]string{"127.0.0.1:18470", "localhost:18470"}, st.AllowHosts...)
	handler := receiver.NewHandler(daemonSecret, hosts, g.hub, testkit.Logger())
	body := []byte(fmt.Sprintf(`{"zen":"Keep it logically awesome.","hook_id":%d,"hook":{"type":"Repository","id":%d}}`, h.ID, h.ID))
	mac := hmac.New(sha256.New, []byte(h.Secret))
	mac.Write(body)
	req := httptest.NewRequest("POST", "/webhook", bytes.NewReader(body))
	// A client omits the default port and a tunnel forwards the host it
	// was asked for, so the Host header is the canonical URL's host.
	canon, _ := parsePublicURL(h.URL)
	req.Host = allowHostFor(canon)
	if req.Host == "" {
		req.Host = "127.0.0.1:18470"
	}
	if g.pingHost != "" {
		req.Host = g.pingHost
	}
	req.Header.Set("X-GitHub-Event", "ping")
	req.Header.Set("X-GitHub-Delivery", "72d3162e-cc78-11e3-81ab-4c9367dc0958")
	req.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	f.h.now = f.h.now.Add(g.pingDelay)
	handler.ServeHTTP(httptest.NewRecorder(), req)
}
