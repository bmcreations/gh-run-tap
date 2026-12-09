package mcpchannel

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/tapsock"
)

// SubscribeArgs are the subscribe tool's arguments.
type SubscribeArgs struct {
	Repo       string `json:"repo" jsonschema:"owner/name of the GitHub repository"`
	SHA        string `json:"sha,omitempty" jsonschema:"commit SHA or prefix, 7 to 64 hex characters"`
	PR         int64  `json:"pr,omitempty" jsonschema:"pull request number, at least 1"`
	Workflow   string `json:"workflow,omitempty" jsonschema:"workflow name, exact and case-sensitive"`
	TTLMinutes int    `json:"ttl_minutes,omitempty" jsonschema:"minutes until the subscription ends, 1 to 10080; default 1440"`
}

// RunState is one run's last known state as the tools report it. title is
// left out on purpose: it never reaches the agent.
type RunState struct {
	Line       string    `json:"line"`
	RunID      int64     `json:"run_id"`
	Attempt    int64     `json:"attempt"`
	Workflow   string    `json:"workflow"`
	Action     string    `json:"action"`
	Conclusion *string   `json:"conclusion"`
	Status     string    `json:"status"`
	SHA        string    `json:"sha"`
	UpdatedAt  time.Time `json:"updated_at"`
	Age        string    `json:"age"`
	URL        string    `json:"url"`
}

// SubscribeResult is the subscribe tool's result.
type SubscribeResult struct {
	SubID     string     `json:"sub_id"`
	ExpiresAt time.Time  `json:"expires_at"`
	CanaryID  string     `json:"canary_id,omitempty"`
	Canary    string     `json:"canary,omitempty"`
	Replayed  []RunState `json:"replayed"`
	Note      string     `json:"note,omitempty"`
	Next      string     `json:"next"`
}

// UnsubscribeArgs are the unsubscribe tool's arguments.
type UnsubscribeArgs struct {
	SubID string `json:"sub_id" jsonschema:"the sub_id subscribe returned"`
}

// UnsubscribeResult is the unsubscribe tool's result.
type UnsubscribeResult struct {
	Removed bool `json:"removed"`
}

// ListResult is the list tool's result.
type ListResult struct {
	Receiver      hub.Status `json:"receiver"`
	CanarySentAt  *time.Time `json:"canary_sent_at"`
	Subscriptions []ListSub  `json:"subscriptions"`
}

// ListSub is one subscription in a list result.
type ListSub struct {
	SubID     string     `json:"sub_id"`
	Repo      string     `json:"repo"`
	SHA       string     `json:"sha,omitempty"`
	PR        int64      `json:"pr,omitempty"`
	Workflow  string     `json:"workflow,omitempty"`
	ExpiresAt time.Time  `json:"expires_at"`
	Runs      []RunState `json:"runs"`
}

func (a *Adapter) addTools() {
	mcp.AddTool(a.server, &mcp.Tool{
		Name: "subscribe",
		Description: "Watch GitHub Actions runs for a repo by commit SHA (or prefix), PR number or workflow name. " +
			"Give repo and exactly one of sha, pr, workflow. Run states then arrive as <channel source=\"gh-run-tap\"> messages. " +
			"The result holds the current state of matching runs the daemon has already seen.",
	}, a.subscribe)
	mcp.AddTool(a.server, &mcp.Tool{
		Name:        "unsubscribe",
		Description: "Stop a subscription by the sub_id subscribe returned.",
	}, a.unsubscribe)
	mcp.AddTool(a.server, &mcp.Tool{
		Name: "list",
		Description: "Receiver status (start time, last delivery, last ping, rejection counters), when the canary was sent, " +
			"and each subscription of this session with its expiry and last known run states. Answers from the daemon's cache; no GitHub call.",
	}, a.list)
}

func (a *Adapter) daemon(ctx context.Context) (*tapsock.Client, error) {
	c, err := a.connect(ctx)
	if err != nil {
		return nil, errNoDaemon
	}
	return c, nil
}

func (a *Adapter) subscribe(ctx context.Context, _ *mcp.CallToolRequest, in SubscribeArgs) (*mcp.CallToolResult, SubscribeResult, error) {
	c, err := a.daemon(ctx)
	if err != nil {
		return nil, SubscribeResult{}, err
	}
	req := tapsock.Request{
		Op: "subscribe", Repo: in.Repo, SHA: in.SHA, PR: in.PR,
		Workflow: in.Workflow, TTLMinutes: in.TTLMinutes,
	}
	var s *sub
	r, err := c.Do(ctx, req, func(r *tapsock.Reply) {
		// Runs on the reader before any later line, so an event for this
		// subscription finds its mapping.
		if r.SubID == "" {
			return
		}
		a.mu.Lock()
		defer a.mu.Unlock()
		a.nextID++
		s = &sub{id: "s" + strconv.Itoa(a.nextID), n: a.nextID, req: req, daemonID: r.SubID}
		if r.ExpiresAt != nil {
			s.expiresAt = *r.ExpiresAt
		}
		a.subs[s.id] = s
		a.byDaemon[r.SubID] = s.id
	})
	if err != nil {
		if errors.Is(err, tapsock.ErrClosed) {
			return nil, SubscribeResult{}, errNoDaemon
		}
		return nil, SubscribeResult{}, fmt.Errorf("subscribe refused: %s", errText(err))
	}
	if s == nil {
		// The hook runs only for an ok reply with a sub_id. The error text
		// is fixed so nothing from the daemon's line reaches the model.
		a.log.Warn("daemon sent an unexpected reply to subscribe", "type", r.Type)
		return nil, SubscribeResult{}, errors.New("subscribe failed: gh-run-tap serve sent an unexpected reply")
	}

	now := a.opts.Now()
	out := SubscribeResult{SubID: s.id, ExpiresAt: s.expiresAt, Replayed: []RunState{}, Note: event.Sanitize(r.Note, lineCap)}
	a.mu.Lock()
	for _, e := range r.Replays {
		out.Replayed = append(out.Replayed, runState(e, now))
		// The session has now seen this state, so a replay after a
		// reconnect must not push it again.
		a.markLocked(runKey(e), runMark{attempt: e.Attempt, rank: event.Rank(e.Action)})
	}
	a.mu.Unlock()

	a.mu.Lock()
	first := a.canaryID == ""
	if first {
		a.canaryID = newCanaryID()
	}
	canaryID := a.canaryID
	a.mu.Unlock()

	if first {
		out.CanaryID = canaryID
		out.Next = fmt.Sprintf("Say in your reply that a canary channel message with canary_id=%q should follow this result. "+
			"If it does not arrive, channels are off for this session: use the list tool or `gh run watch <run_id> --exit-status` instead.", canaryID)
		content, meta := clean("gh-run-tap canary: channel messages reach this session.",
			map[string]string{"kind": "canary", "canary_id": canaryID})
		if a.tr != nil {
			a.tr.queueAfterSubscribe(content, meta, func() {
				t := a.opts.Now().UTC()
				a.mu.Lock()
				a.canarySentAt = &t
				a.mu.Unlock()
			})
		}
	} else {
		out.Canary = "already sent"
		out.Next = "Run states for this subscription arrive as channel messages. Call unsubscribe when the wait is over."
	}
	return nil, out, nil
}

func (a *Adapter) unsubscribe(ctx context.Context, _ *mcp.CallToolRequest, in UnsubscribeArgs) (*mcp.CallToolResult, UnsubscribeResult, error) {
	c, err := a.daemon(ctx)
	if err != nil {
		return nil, UnsubscribeResult{}, err
	}
	s := a.removeSub(in.SubID)
	if s == nil {
		return nil, UnsubscribeResult{Removed: false}, nil
	}
	if s.daemonID != "" {
		if _, err := c.Do(ctx, tapsock.Request{Op: "unsubscribe", SubID: s.daemonID}, nil); errors.Is(err, tapsock.ErrClosed) {
			// The daemon dropped the connection, and the subscription with
			// it; the reconnect will not re-send it.
			a.log.Debug("unsubscribe after the daemon went away", "sub_id", s.id)
		}
	}
	return nil, UnsubscribeResult{Removed: true}, nil
}

func (a *Adapter) list(ctx context.Context, _ *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, ListResult, error) {
	c, err := a.daemon(ctx)
	if err != nil {
		return nil, ListResult{}, err
	}
	r, err := c.Do(ctx, tapsock.Request{Op: "list"}, nil)
	if err != nil {
		if errors.Is(err, tapsock.ErrClosed) {
			return nil, ListResult{}, errNoDaemon
		}
		return nil, ListResult{}, fmt.Errorf("list failed: %s", errText(err))
	}
	out := ListResult{Subscriptions: []ListSub{}}
	if r.Status != nil {
		out.Receiver = *r.Status
	}
	a.mu.Lock()
	out.CanarySentAt = a.canarySentAt
	for _, si := range r.Subscriptions {
		id, ok := a.byDaemon[si.ID]
		if !ok {
			continue
		}
		ls := ListSub{
			SubID: id, Repo: event.Sanitize(si.Repo, metaValueCap), SHA: event.Sanitize(si.SHA, metaValueCap),
			PR: si.PR, Workflow: event.Sanitize(si.Workflow, metaValueCap),
			ExpiresAt: si.ExpiresAt, Runs: []RunState{},
		}
		for _, ri := range si.Runs {
			ls.Runs = append(ls.Runs, cleanRun(RunState{
				Line: ri.Line, RunID: ri.RunID, Attempt: ri.Attempt, Workflow: ri.Workflow,
				Action: ri.Action, Conclusion: ri.Conclusion, Status: ri.Status, SHA: ri.SHA,
				UpdatedAt: ri.UpdatedAt, Age: ri.Age, URL: ri.URL,
			}))
		}
		out.Subscriptions = append(out.Subscriptions, ls)
	}
	order := map[string]int{}
	for id, s := range a.subs {
		order[id] = s.n
	}
	a.mu.Unlock()
	sort.SliceStable(out.Subscriptions, func(i, j int) bool {
		return order[out.Subscriptions[i].SubID] < order[out.Subscriptions[j].SubID]
	})
	return nil, out, nil
}

func runState(e *event.Event, now time.Time) RunState {
	return cleanRun(RunState{
		Line: e.Line, RunID: e.RunID, Attempt: e.Attempt, Workflow: e.Workflow,
		Action: e.Action, Conclusion: e.Conclusion, Status: e.Status, SHA: e.SHA,
		UpdatedAt: e.UpdatedAt, Age: event.Age(now.Sub(e.UpdatedAt)), URL: e.URL,
	})
}

// cleanRun applies the untrusted-text rule to a tool-result run state, as
// push does for channel messages.
func cleanRun(s RunState) RunState {
	s.Line = event.Sanitize(s.Line, lineCap)
	s.Workflow = event.Sanitize(s.Workflow, metaValueCap)
	s.Action = event.Sanitize(s.Action, metaValueCap)
	s.Status = event.Sanitize(s.Status, metaValueCap)
	s.SHA = event.Sanitize(s.SHA, metaValueCap)
	s.URL = event.Sanitize(s.URL, lineCap)
	if s.Conclusion != nil {
		c := event.Sanitize(*s.Conclusion, metaValueCap)
		s.Conclusion = &c
	}
	return s
}
