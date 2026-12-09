// Package event turns a verified workflow_run payload into the normalized
// event of spec section 3.1 and formats its one-line summary (section 3.2).
package event

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// MaxPRs is how many pull request numbers an event carries. Matching uses
// the full list (spec section 9).
const MaxPRs = 8

// Event is a normalized workflow_run delivery. Only these fields leave the
// normalizer; the rest of the payload is discarded.
type Event struct {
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

	// allPRs is the full pull_requests list, used for matching only.
	allPRs []int64
}

// AllPRs returns every pull request number the payload named.
func (e *Event) AllPRs() []int64 { return e.allPRs }

// Rank orders actions: requested < in_progress < completed.
func Rank(action string) int {
	switch action {
	case "requested":
		return 1
	case "in_progress":
		return 2
	case "completed":
		return 3
	}
	return 0
}

// Repository name limits, checked 2026-12-09:
//   - name ≤ 100: docs.github.com, "Creating a new repository", says the
//     name "must not exceed 100 characters, and can only contain ASCII
//     letters, digits, and the characters ., -, and _".
//   - owner ≤ 39: not found in GitHub's docs. A GitHub Community discussion
//     (orgs/community/discussions/133913) and a third-party list of limits
//     give 39; treat it as unverified.
//
// The owner pattern keeps the spec's wider character set; GitHub owners use
// letters, digits and hyphens only, so this accepts a superset.
var (
	ownerRe = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,39}$`)
	nameRe  = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,100}$`)
	tokenRe = regexp.MustCompile(`^[a-z_]{1,32}$`)
	shaRe   = regexp.MustCompile(`^(?:[0-9a-f]{40}|[0-9a-f]{64})$`)
	guidRe  = regexp.MustCompile(`^[0-9A-Za-z-]{1,64}$`)
)

// ValidOwner reports whether s is a user or organization name within the
// owner rule ValidRepo applies.
func ValidOwner(s string) bool { return ownerRe.MatchString(s) }

// ValidRepo reports whether s is owner/name within GitHub's limits.
func ValidRepo(s string) bool {
	owner, name, ok := strings.Cut(s, "/")
	return ok && ownerRe.MatchString(owner) && nameRe.MatchString(name)
}

var conclusions = map[string]bool{
	"success": true, "failure": true, "neutral": true, "cancelled": true,
	"timed_out": true, "action_required": true, "stale": true, "skipped": true,
	"startup_failure": true,
}

// ErrDrop wraps every reason the normalizer drops a payload.
var ErrDrop = errors.New("dropped")

func drop(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrDrop, fmt.Sprintf(format, a...))
}

type payload struct {
	Action     json.RawMessage `json:"action"`
	Repository *struct {
		FullName json.RawMessage `json:"full_name"`
	} `json:"repository"`
	Workflow *struct {
		Name json.RawMessage `json:"name"`
	} `json:"workflow"`
	WorkflowRun *struct {
		ID           json.RawMessage `json:"id"`
		RunAttempt   json.RawMessage `json:"run_attempt"`
		Conclusion   json.RawMessage `json:"conclusion"`
		Status       json.RawMessage `json:"status"`
		Event        json.RawMessage `json:"event"`
		HeadSHA      json.RawMessage `json:"head_sha"`
		HeadBranch   json.RawMessage `json:"head_branch"`
		DisplayTitle json.RawMessage `json:"display_title"`
		UpdatedAt    json.RawMessage `json:"updated_at"`
		PullRequests []struct {
			Number json.RawMessage `json:"number"`
		} `json:"pull_requests"`
	} `json:"workflow_run"`
}

// str returns the JSON string in raw, or false for null, absence or any
// other type.
func str(raw json.RawMessage) (string, bool) {
	var s string
	if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &s) != nil {
		return "", false
	}
	return s, true
}

// posInt returns the positive integer in raw. Fractions, exponents,
// strings and values that overflow int64 are refused.
func posInt(raw json.RawMessage) (int64, bool) {
	n, err := strconv.ParseInt(string(raw), 10, 64)
	return n, err == nil && n > 0
}

// Normalize builds an Event from a verified workflow_run body and the
// X-GitHub-Delivery header. Any error wraps ErrDrop.
func Normalize(body []byte, delivery string) (*Event, error) {
	if !guidRe.MatchString(delivery) {
		return nil, drop("delivery id")
	}
	var p payload
	if err := json.Unmarshal(body, &p); err != nil {
		return nil, drop("shape: %v", err)
	}
	if p.Repository == nil || p.WorkflowRun == nil {
		return nil, drop("missing repository or workflow_run")
	}
	wr := p.WorkflowRun
	e := &Event{Delivery: delivery}

	repo, _ := str(p.Repository.FullName)
	e.Repo = strings.ToLower(repo)
	if !ValidRepo(e.Repo) {
		return nil, drop("repo")
	}
	var ok bool
	if e.RunID, ok = posInt(wr.ID); !ok {
		return nil, drop("run id")
	}
	if e.Attempt, ok = posInt(wr.RunAttempt); !ok {
		return nil, drop("run attempt")
	}
	e.Action, _ = str(p.Action)
	if Rank(e.Action) == 0 {
		return nil, drop("action")
	}
	// Conclusion is keyed on the action, not on status: a requested
	// delivery that carries a conclusion still reports none.
	if e.Action == "completed" {
		c, _ := str(wr.Conclusion)
		if !conclusions[c] {
			c = "unknown"
		}
		e.Conclusion = &c
	}
	e.Status = token(wr.Status)
	e.Trigger = token(wr.Event)

	name := ""
	if p.Workflow != nil {
		name, _ = str(p.Workflow.Name)
	}
	if e.Workflow = Sanitize(name, WorkflowCap); e.Workflow == "" {
		e.Workflow = "unknown"
	}
	if e.SHA, _ = str(wr.HeadSHA); !shaRe.MatchString(e.SHA) {
		return nil, drop("head sha")
	}
	if b, ok := str(wr.HeadBranch); ok {
		b = Sanitize(b, BranchCap)
		e.Branch = &b
	}
	title, _ := str(wr.DisplayTitle)
	e.Title = Sanitize(title, TitleCap)

	e.PRs = []int64{}
	for _, pr := range wr.PullRequests {
		if n, ok := posInt(pr.Number); ok {
			e.allPRs = append(e.allPRs, n)
		}
	}
	e.PRs = append(e.PRs, e.allPRs[:min(len(e.allPRs), MaxPRs)]...)

	up, _ := str(wr.UpdatedAt)
	t, err := time.Parse(time.RFC3339, up)
	if err != nil {
		return nil, drop("updated_at")
	}
	e.UpdatedAt = t.UTC()
	e.URL = fmt.Sprintf("https://github.com/%s/actions/runs/%d", e.Repo, e.RunID)
	e.Line = Line(e, time.Time{})
	return e, nil
}

func token(raw json.RawMessage) string {
	if s, ok := str(raw); ok && tokenRe.MatchString(s) {
		return s
	}
	return "unknown"
}

// State is the state part of a line: requested, in_progress or
// completed/<conclusion>.
func State(e *Event) string {
	if e.Action == "completed" && e.Conclusion != nil {
		return "completed/" + *e.Conclusion
	}
	return e.Action
}

// Line formats e as in spec section 3.2. When e.Replay is set, the age is
// measured from e.UpdatedAt to now.
func Line(e *Event, now time.Time) string {
	var b strings.Builder
	b.WriteString(e.Workflow)
	b.WriteByte(' ')
	b.WriteString(State(e))
	if e.Attempt > 1 {
		fmt.Fprintf(&b, " (attempt %d)", e.Attempt)
	}
	if e.Replay {
		fmt.Fprintf(&b, " (replay, %s old)", Age(now.Sub(e.UpdatedAt)))
	}
	b.WriteByte(' ')
	b.WriteString(e.URL)
	return b.String()
}

// Age formats d as 45s, 14m or 3h5m.
func Age(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d/time.Second))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d/time.Minute))
	}
	h, m := int(d/time.Hour), int(d%time.Hour/time.Minute)
	if m == 0 {
		return fmt.Sprintf("%dh", h)
	}
	return fmt.Sprintf("%dh%dm", h, m)
}

// Clone returns a copy of e that shares no slices with it.
func (e *Event) Clone() *Event {
	c := *e
	c.PRs = append([]int64(nil), e.PRs...)
	c.allPRs = append([]int64(nil), e.allPRs...)
	c.SubIDs = append([]string(nil), e.SubIDs...)
	return &c
}
