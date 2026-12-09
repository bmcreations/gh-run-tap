// Package tapsock is the harness-neutral delivery surface of spec section
// 6: a Unix socket that speaks NDJSON. The server side wraps the hub; the
// client side is what every adapter uses.
package tapsock

import (
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/hub"
)

// Caps from spec section 9.
const (
	MaxConns   = 32
	QueueCap   = 256
	MaxReqLine = 4 << 10
)

// Request is one line a client sends.
type Request struct {
	Op         string     `json:"op"`
	Repo       string     `json:"repo,omitempty"`
	SHA        string     `json:"sha,omitempty"`
	PR         int64      `json:"pr,omitempty"`
	Workflow   string     `json:"workflow,omitempty"`
	TTLMinutes int        `json:"ttl_minutes,omitempty"`
	ExpiresAt  *time.Time `json:"expires_at,omitempty"`
	SubID      string     `json:"sub_id,omitempty"`
}

// PRNote is attached to every PR subscription (spec section 3.3).
const PRNote = "pull_requests can be empty for a real PR (it was empty in GitHub's documented requested example, and fork PRs are unverified), so a PR subscription may stay silent. Also subscribe to the PR's head SHA."

// Line types the daemon sends.
const (
	TypeHello   = "hello"
	TypeOK      = "ok"
	TypeError   = "error"
	TypeList    = "list"
	TypeStatus  = "status"
	TypeEvent   = "event"
	TypeGap     = "gap"
	TypeExpired = "expired"
)

// Hello is the first line on every connection.
type Hello struct {
	Type string `json:"type"`
	V    int    `json:"v"`
}

// Reply is the union of the lines a daemon answers a request with.
type Reply struct {
	Type string `json:"type"`

	// ok to subscribe
	SubID     string     `json:"sub_id,omitempty"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	Replayed  *int       `json:"replayed,omitempty"`
	Note      string     `json:"note,omitempty"`
	// ok to unsubscribe
	Removed *bool `json:"removed,omitempty"`

	// error
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`

	// list
	Subscriptions []hub.SubInfo `json:"subscriptions,omitempty"`
	// list and status
	Status *hub.Status `json:"status,omitempty"`

	// Replays holds the events that followed an ok with replayed > 0.
	// The client fills it; it is never on the wire.
	Replays []*event.Event `json:"-"`
}

// EventLine is an event as it goes on the wire.
type EventLine struct {
	Type string `json:"type"`
	*event.Event
}

// Message is an unsolicited line: event, gap or expired.
type Message struct {
	Type    string       `json:"type"`
	Event   *event.Event `json:"-"`
	Dropped int          `json:"dropped,omitempty"`
	SubID   string       `json:"sub_id,omitempty"`
}
