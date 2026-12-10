package tapclient

import (
	"strconv"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/hub"
)

// Caps every surface applies again, whatever the daemon already did
// (spec section 4.4). LineCap also bounds url.
const (
	ValueCap = 140
	LineCap  = 400
)

// RunState is the agent-facing projection of one run state (Slice 2 spec
// section 4.3). title, delivery and daemon sub ids are left out on purpose:
// they never leave this package.
type RunState struct {
	Line       string    `json:"line"`
	Repo       string    `json:"repo"`
	RunID      int64     `json:"run_id"`
	Attempt    int64     `json:"attempt"`
	Workflow   string    `json:"workflow"`
	Action     string    `json:"action"`
	Conclusion *string   `json:"conclusion"`
	Status     string    `json:"status"`
	SHA        string    `json:"sha"`
	Branch     *string   `json:"branch"`
	UpdatedAt  time.Time `json:"updated_at"`
	Age        string    `json:"age"`
	URL        string    `json:"url"`
	Replay     bool      `json:"replay"`
	// StuckS and PolledAt are set when the daemon reports the run
	// unchanged past the stuck threshold (slice 4 spec section 5.2).
	StuckS   int64      `json:"stuck_s,omitempty"`
	PolledAt *time.Time `json:"polled_at,omitempty"`
}

// State projects e. replay is ORed with e.Replay.
func State(e *event.Event, now time.Time, replay bool) RunState {
	return Clean(RunState{
		Line: e.Line, Repo: e.Repo, RunID: e.RunID, Attempt: e.Attempt,
		Workflow: e.Workflow, Action: e.Action, Conclusion: e.Conclusion,
		Status: e.Status, SHA: e.SHA, Branch: e.Branch, UpdatedAt: e.UpdatedAt,
		Age: event.Age(now.Sub(e.UpdatedAt)), URL: e.URL, Replay: replay || e.Replay,
		StuckS: e.StuckS, PolledAt: e.PolledAt,
	})
}

// FromInfo projects a list reply's run. The daemon's list carries no
// branch, so Branch stays nil.
func FromInfo(repo string, ri hub.RunInfo) RunState {
	return Clean(RunState{
		Line: ri.Line, Repo: repo, RunID: ri.RunID, Attempt: ri.Attempt,
		Workflow: ri.Workflow, Action: ri.Action, Conclusion: ri.Conclusion,
		Status: ri.Status, SHA: ri.SHA, UpdatedAt: ri.UpdatedAt, Age: ri.Age, URL: ri.URL,
	})
}

// Clean applies the untrusted-text rule to every string of s.
func Clean(s RunState) RunState {
	s.Line = event.Sanitize(s.Line, LineCap)
	s.URL = event.Sanitize(s.URL, LineCap)
	s.Repo = event.Sanitize(s.Repo, ValueCap)
	s.Workflow = event.Sanitize(s.Workflow, ValueCap)
	s.Action = event.Sanitize(s.Action, ValueCap)
	s.Status = event.Sanitize(s.Status, ValueCap)
	s.SHA = event.Sanitize(s.SHA, ValueCap)
	s.Age = event.Sanitize(s.Age, ValueCap)
	if s.Conclusion != nil {
		c := event.Sanitize(*s.Conclusion, ValueCap)
		s.Conclusion = &c
	}
	if s.Branch != nil {
		b := event.Sanitize(*s.Branch, ValueCap)
		s.Branch = &b
	}
	return s
}

// Red reports whether a state is completed with a conclusion other than
// success, neutral or skipped.
func Red(action string, conclusion *string) bool {
	if action != "completed" {
		return false
	}
	if conclusion == nil {
		return true
	}
	switch *conclusion {
	case "success", "neutral", "skipped":
		return false
	}
	return true
}

// runMark is a run's state position: attempt, then action rank.
type runMark struct {
	attempt int64
	rank    int
}

func (m runMark) less(o runMark) bool {
	return m.attempt < o.attempt || (m.attempt == o.attempt && m.rank < o.rank)
}

func markOf(e *event.Event) runMark {
	return runMark{attempt: e.Attempt, rank: event.Rank(e.Action)}
}

func runKey(e *event.Event) string {
	return e.Repo + "#" + strconv.FormatInt(e.RunID, 10)
}

// Text line kinds (Slice 2 spec section 4.2). The kind is the first token
// of every stdout line, so a workflow name cannot pass for a notice.
const (
	KindRun     = "run"
	KindGap     = "gap"
	KindDown    = "down"
	KindExpired = "expired"
)

// Fixed notice lines.
const (
	TextGapReconnect = "gap reconnected: events may have been missed"
	TextDown         = "down daemon unreachable, retrying"
	TextExpired      = "expired subscription ended"
)

// TextGapDropped is the notice for a daemon-reported overflow.
func TextGapDropped(n int) string {
	return "gap dropped " + strconv.Itoa(n) + ": the reader fell behind"
}

// TextRun is "run " plus the spec section 3.2 line, sanitized again.
func TextRun(line string) string {
	return KindRun + " " + event.Sanitize(line, LineCap)
}

// JSONRun is a run NDJSON object: the RunState with "type":"run".
type JSONRun struct {
	Type string `json:"type"`
	RunState
}

// JSONGap is a gap NDJSON object.
type JSONGap struct {
	Type    string `json:"type"`
	Reason  string `json:"reason"`
	Dropped int    `json:"dropped"`
}

// JSONNotice is a down or expired NDJSON object.
type JSONNotice struct {
	Type string `json:"type"`
}
