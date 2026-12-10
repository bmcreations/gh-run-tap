// Package testkit holds helpers shared by the tests: the vendored octokit
// fixtures, signing with a synthetic secret, short socket paths and a
// capture of everything tests log or read, which TestMain scans for the
// secret (spec section 8, check 9).
package testkit

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
)

// Secret is the synthetic webhook secret every test uses. It is not a real
// secret anywhere.
const Secret = "synthetic-test-secret-0123456789abcdef"

// Now is a clock inside the freshness window of the octokit fixtures,
// whose updated_at is 2020-10-05T16:33Z.
var Now = time.Date(2020, 10, 5, 16, 40, 0, 0, time.UTC)

// Clock returns a fixed clock at t.
func Clock(t time.Time) func() time.Time { return func() time.Time { return t } }

// Fixture facts shared by the octokit payloads.
const (
	Repo     = "octo-org/octo-repo"
	RunID    = 289782451
	SHA      = "3484a3fb816e0859fd6e1cea078d76385ff50625"
	Workflow = "test"
	PR       = 2
	RunURL   = "https://github.com/octo-org/octo-repo/actions/runs/289782451"
)

// Fixtures names the vendored octokit payloads.
var Fixtures = []string{
	"completed.payload.json",
	"completed.with-pull-requests.payload.json",
	"requested.payload.json",
	"requested.with-conclusion.payload.json",
}

func dir() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "testdata", "octokit")
}

// Fixture returns a vendored payload's bytes.
func Fixture(t testing.TB, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir(), name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Mutate decodes body, applies f and encodes it again.
func Mutate(t testing.TB, body []byte, f func(p map[string]any)) []byte {
	t.Helper()
	var p map[string]any
	if err := json.Unmarshal(body, &p); err != nil {
		t.Fatal(err)
	}
	f(p)
	b, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Run returns the workflow_run object of a decoded payload.
func Run(p map[string]any) map[string]any { return p["workflow_run"].(map[string]any) }

// InProgress derives an in_progress delivery from requested.payload.json,
// since octokit has no in_progress example.
func InProgress(t testing.TB) []byte {
	return Mutate(t, Fixture(t, "requested.payload.json"), func(p map[string]any) {
		p["action"] = "in_progress"
		Run(p)["status"] = "in_progress"
		Run(p)["updated_at"] = "2020-10-05T16:33:30Z"
	})
}

// Sign returns the X-Hub-Signature-256 value for body.
func Sign(secret string, body []byte) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write(body)
	return "sha256=" + hex.EncodeToString(m.Sum(nil))
}

// SocketDir returns a new short directory for a Unix socket. macOS caps a
// socket path at 104 bytes, which t.TempDir paths can exceed.
func SocketDir(t testing.TB) string {
	t.Helper()
	d, err := os.MkdirTemp("/tmp", "grt")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(d) })
	return d
}

// capture holds everything tests logged or read from a socket or MCP
// connection.
var capture struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

type captureWriter struct{}

func (captureWriter) Write(p []byte) (int, error) {
	capture.mu.Lock()
	defer capture.mu.Unlock()
	return capture.buf.Write(p)
}

// Capture is a writer into the shared capture.
var Capture io.Writer = captureWriter{}

// Logger returns a logger that writes into the capture.
func Logger() *slog.Logger {
	return slog.New(slog.NewTextHandler(Capture, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// Record adds b to the capture.
func Record(b []byte) { Capture.Write(b) }

// Captured returns how many bytes were captured.
func Captured() int {
	capture.mu.Lock()
	defer capture.mu.Unlock()
	return capture.buf.Len()
}

// Main runs the tests, then fails the run if the capture holds Secret.
func Main(m *testing.M) int {
	code := m.Run()
	capture.mu.Lock()
	leaked := bytes.Contains(capture.buf.Bytes(), []byte(Secret))
	n := capture.buf.Len()
	capture.mu.Unlock()
	if leaked {
		fmt.Fprintln(os.Stderr, "FAIL: the test secret appeared in captured logs or socket output")
		return 1
	}
	if code == 0 && testing.Verbose() {
		fmt.Fprintf(os.Stderr, "secret leak scan: %d captured bytes, no secret\n", n)
	}
	return code
}

// RESTRun turns a webhook payload into the REST run object a poll of the
// same run returns, in the reconciler's projection: the workflow name
// moves to the run's name and repository keeps only full_name. mutate,
// when not nil, edits the run object before it is encoded.
func RESTRun(t testing.TB, body []byte, mutate func(run map[string]any)) []byte {
	t.Helper()
	var p map[string]any
	if err := json.Unmarshal(body, &p); err != nil {
		t.Fatal(err)
	}
	r := Run(p)
	out := map[string]any{"repository": map[string]any{"full_name": p["repository"].(map[string]any)["full_name"]}}
	if w, ok := p["workflow"].(map[string]any); ok {
		out["name"] = w["name"]
	}
	for _, k := range []string{"id", "display_title", "head_branch", "head_sha", "event", "status", "conclusion", "run_attempt", "updated_at"} {
		out[k] = r[k]
	}
	prs := []any{}
	if list, ok := r["pull_requests"].([]any); ok {
		for _, pr := range list {
			prs = append(prs, map[string]any{"number": pr.(map[string]any)["number"]})
		}
	}
	out["pull_requests"] = prs
	if mutate != nil {
		mutate(out)
	}
	b, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
