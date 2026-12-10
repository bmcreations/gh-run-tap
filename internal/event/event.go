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

	// StuckS and PolledAt are set only on a stuck notice and on a replay
	// of a stuck entry (slice 4 spec section 5.2): seconds the run has
	// held this attempt and state, and the poll that confirmed it.
	StuckS   int64      `json:"stuck_s,omitempty"`
	PolledAt *time.Time `json:"polled_at,omitempty"`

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
	// The poll path names its events poll-<run>-<attempt>-<rank>; a
	// webhook may not take one of those ids and so pre-fill the dedupe
	// set against a poll (slice 4 spec section 4.4).
	if strings.HasPrefix(delivery, PollPrefix) {
		return nil, drop("delivery id uses the reserved %s prefix", PollPrefix)
	}
	var p payload
	if err := json.Unmarshal(body, &p); err != nil {
		return nil, drop("shape: %v", err)
	}
	if p.Repository == nil || p.WorkflowRun == nil {
		return nil, drop("missing repository or workflow_run")
	}
	wr := p.WorkflowRun
	f := Fields{Delivery: delivery}
	f.Repo, _ = str(p.Repository.FullName)
	// A value posInt refuses leaves 0 or less, which Build drops after
	// the repo check, in the order Normalize always checked them.
	if n, ok := posInt(wr.ID); ok {
		f.RunID = n
	}
	if n, ok := posInt(wr.RunAttempt); ok {
		f.Attempt = n
	}
	f.Action, _ = str(p.Action)
	f.Conclusion, _ = str(wr.Conclusion)
	f.Status, _ = str(wr.Status)
	f.Trigger, _ = str(wr.Event)
	if p.Workflow != nil {
		f.Workflow, _ = str(p.Workflow.Name)
	}
	f.SHA, _ = str(wr.HeadSHA)
	if b, ok := str(wr.HeadBranch); ok {
		f.Branch = &b
	}
	f.Title, _ = str(wr.DisplayTitle)
	for _, pr := range wr.PullRequests {
		if n, ok := posInt(pr.Number); ok {
			f.PRs = append(f.PRs, n)
		}
	}
	f.UpdatedAt, _ = str(wr.UpdatedAt)
	return Build(f)
}

// PollPrefix starts the delivery id of every event the reconciler builds.
const PollPrefix = "poll-"

// ErrRepoMismatch is FromRun's error for a run whose repository is not
// the one the request named. It wraps ErrDrop.
var ErrRepoMismatch = fmt.Errorf("%w: repository.full_name is not the requested repo", ErrDrop)

// restRun is a run object from the REST API, or the reconciler's
// projection of one: name sits at the top level and there is no action.
type restRun struct {
	ID           json.RawMessage `json:"id"`
	Name         json.RawMessage `json:"name"`
	DisplayTitle json.RawMessage `json:"display_title"`
	HeadBranch   json.RawMessage `json:"head_branch"`
	HeadSHA      json.RawMessage `json:"head_sha"`
	Event        json.RawMessage `json:"event"`
	Status       json.RawMessage `json:"status"`
	Conclusion   json.RawMessage `json:"conclusion"`
	RunAttempt   json.RawMessage `json:"run_attempt"`
	UpdatedAt    json.RawMessage `json:"updated_at"`
	PullRequests []struct {
		Number json.RawMessage `json:"number"`
	} `json:"pull_requests"`
	Repository *struct {
		FullName json.RawMessage `json:"full_name"`
	} `json:"repository"`
}

// pollAction maps a REST run status to the webhook action it stands for
// (slice 4 spec section 4.4). Any other status drops the run.
var pollAction = map[string]string{
	"completed":   "completed",
	"in_progress": "in_progress",
	"queued":      "requested",
	"requested":   "requested",
	"waiting":     "requested",
	"pending":     "requested",
}

// FromRun builds an Event from one REST run object found by a poll of
// repo (slice 4 spec section 4.4). It goes through Build, so it applies
// Normalize's validation and Sanitize calls. The delivery id is
// poll-<run_id>-<attempt>-<rank>. prs are added to the run's own
// pull_requests: the response alone is not trusted to list them. A run
// whose repository.full_name is not repo fails with ErrRepoMismatch; any
// other error wraps ErrDrop.
func FromRun(repo string, raw []byte, prs []int64) (*Event, error) {
	var r restRun
	if err := json.Unmarshal(raw, &r); err != nil {
		return nil, drop("shape: %v", err)
	}
	if r.Repository == nil {
		return nil, drop("missing repository")
	}
	full, _ := str(r.Repository.FullName)
	if !strings.EqualFold(full, repo) {
		return nil, ErrRepoMismatch
	}
	status, _ := str(r.Status)
	action, ok := pollAction[status]
	if !ok {
		return nil, drop("status")
	}
	f := Fields{Repo: repo, Action: action, Status: status}
	if n, ok := posInt(r.ID); ok {
		f.RunID = n
	}
	if n, ok := posInt(r.RunAttempt); ok {
		f.Attempt = n
	}
	f.Delivery = fmt.Sprintf("%s%d-%d-%d", PollPrefix, f.RunID, f.Attempt, Rank(action))
	f.Conclusion, _ = str(r.Conclusion)
	f.Trigger, _ = str(r.Event)
	f.Workflow, _ = str(r.Name)
	f.SHA, _ = str(r.HeadSHA)
	if b, ok := str(r.HeadBranch); ok {
		f.Branch = &b
	}
	f.Title, _ = str(r.DisplayTitle)
	for _, pr := range r.PullRequests {
		if n, ok := posInt(pr.Number); ok {
			f.PRs = append(f.PRs, n)
		}
	}
	f.PRs = append(f.PRs, prs...)
	f.UpdatedAt, _ = str(r.UpdatedAt)
	return Build(f)
}

// MergePRs sets e's pull request numbers to first followed by its own,
// without repeats, keeping at most limit. The wire list stays the first
// MaxPRs of them.
func (e *Event) MergePRs(first []int64, limit int) {
	all := make([]int64, 0, len(first)+len(e.allPRs))
	seen := map[int64]bool{}
	for _, list := range [][]int64{first, e.allPRs} {
		for _, n := range list {
			if n > 0 && !seen[n] && len(all) < limit {
				seen[n] = true
				all = append(all, n)
			}
		}
	}
	e.allPRs = all
	e.PRs = append([]int64{}, all[:min(len(all), MaxPRs)]...)
}

// Fields are a run's values before validation: what Normalize reads from a
// webhook body, or what a restored snapshot holds. Build checks and
// sanitizes every one, so a caller passes them as found.
type Fields struct {
	Delivery   string
	Repo       string
	RunID      int64
	Attempt    int64
	Action     string
	Conclusion string // "" for null
	Status     string
	Trigger    string
	Workflow   string
	SHA        string
	Branch     *string // nil for null
	Title      string
	PRs        []int64
	UpdatedAt  string // RFC 3339
}

// Build validates and sanitizes f into an Event, applying the rules
// Normalize applies to a webhook. An already normalized event's fields
// build the same event again. Any error wraps ErrDrop.
func Build(f Fields) (*Event, error) {
	if !guidRe.MatchString(f.Delivery) {
		return nil, drop("delivery id")
	}
	e := &Event{Delivery: f.Delivery}
	e.Repo = strings.ToLower(f.Repo)
	if !ValidRepo(e.Repo) {
		return nil, drop("repo")
	}
	if f.RunID <= 0 {
		return nil, drop("run id")
	}
	if f.Attempt <= 0 {
		return nil, drop("run attempt")
	}
	e.RunID, e.Attempt = f.RunID, f.Attempt
	e.Action = f.Action
	if Rank(e.Action) == 0 {
		return nil, drop("action")
	}
	// Conclusion is keyed on the action, not on status: a requested
	// delivery that carries a conclusion still reports none.
	if e.Action == "completed" {
		c := f.Conclusion
		if !conclusions[c] {
			c = "unknown"
		}
		e.Conclusion = &c
	}
	e.Status = tokenOf(f.Status)
	e.Trigger = tokenOf(f.Trigger)
	if e.Workflow = Sanitize(f.Workflow, WorkflowCap); e.Workflow == "" {
		e.Workflow = "unknown"
	}
	if e.SHA = f.SHA; !shaRe.MatchString(e.SHA) {
		return nil, drop("head sha")
	}
	if f.Branch != nil {
		b := Sanitize(*f.Branch, BranchCap)
		e.Branch = &b
	}
	e.Title = Sanitize(f.Title, TitleCap)

	e.PRs = []int64{}
	for _, n := range f.PRs {
		if n > 0 {
			e.allPRs = append(e.allPRs, n)
		}
	}
	e.PRs = append(e.PRs, e.allPRs[:min(len(e.allPRs), MaxPRs)]...)

	t, err := time.Parse(time.RFC3339, f.UpdatedAt)
	if err != nil {
		return nil, drop("updated_at")
	}
	e.UpdatedAt = t.UTC()
	e.URL = fmt.Sprintf("https://github.com/%s/actions/runs/%d", e.Repo, e.RunID)
	e.Line = Line(e, time.Time{})
	return e, nil
}

// Fields returns e's values in the form Build takes, with every pull
// request number. Build(e.Fields()) gives e back.
func (e *Event) Fields() Fields {
	f := Fields{
		Delivery: e.Delivery, Repo: e.Repo, RunID: e.RunID, Attempt: e.Attempt,
		Action: e.Action, Status: e.Status, Trigger: e.Trigger, Workflow: e.Workflow,
		SHA: e.SHA, Title: e.Title, PRs: append([]int64(nil), e.allPRs...),
		UpdatedAt: e.UpdatedAt.UTC().Format(time.RFC3339Nano),
	}
	if e.Conclusion != nil {
		f.Conclusion = *e.Conclusion
	}
	if e.Branch != nil {
		b := *e.Branch
		f.Branch = &b
	}
	return f
}

// ValidDelivery reports whether s fits the X-GitHub-Delivery pattern
// Normalize accepts.
func ValidDelivery(s string) bool { return guidRe.MatchString(s) }

func tokenOf(s string) string {
	if tokenRe.MatchString(s) {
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
	if e.StuckS > 0 {
		fmt.Fprintf(&b, " (stuck %s)", Age(time.Duration(e.StuckS)*time.Second))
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
	if e.PolledAt != nil {
		t := *e.PolledAt
		c.PolledAt = &t
	}
	return &c
}
