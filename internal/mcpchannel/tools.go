package mcpchannel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/tapclient"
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
type RunState = tapclient.RunState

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

// WaitArgs are the wait tool's arguments.
type WaitArgs struct {
	Repo           string `json:"repo"`
	SHA            string `json:"sha,omitempty"`
	PR             int64  `json:"pr,omitempty"`
	Workflow       string `json:"workflow,omitempty"`
	Until          string `json:"until,omitempty"`
	TimeoutSeconds int    `json:"timeout_seconds,omitempty"`
	After          string `json:"after,omitempty"`
}

// WaitResult is the wait tool's result.
type WaitResult = tapclient.WaitResult

// waitInputSchema is the Slice 2 spec section 5.2 schema, verbatim plus
// descriptions.
var waitInputSchema = json.RawMessage(`{
  "type": "object",
  "required": ["repo"],
  "additionalProperties": false,
  "properties": {
    "repo": {"type": "string", "description": "owner/name of the GitHub repository"},
    "sha": {"type": "string", "description": "commit SHA or prefix, 7 to 64 hex characters"},
    "pr": {"type": "integer", "minimum": 1, "description": "pull request number"},
    "workflow": {"type": "string", "description": "workflow name, exact and case-sensitive"},
    "until": {"enum": ["settled", "completed", "change"], "default": "settled",
      "description": "settled: every known run completed and 10 s of quiet, or at once on a failed run; completed: any run completes; change: any new state"},
    "timeout_seconds": {"type": "integer", "minimum": 1, "maximum": 3600, "default": 55},
    "after": {"type": "string", "maxLength": 2048, "description": "the cursor of an earlier wait result"}
  }
}`)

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
	mcp.AddTool(a.server, &mcp.Tool{
		Name: "wait",
		Description: "Block until GitHub Actions runs for a repo and one of sha, pr, workflow reach a condition, or until timeout_seconds. " +
			"Needs no subscribe and sends no channel message. Pass the result's cursor back as after on the next call. " +
			"outcome timeout means not yet, not failure.",
		InputSchema: waitInputSchema,
	}, a.wait)
}

func (a *Adapter) daemon(ctx context.Context) error {
	if err := a.sess.Connect(ctx); err != nil {
		return errNoDaemon
	}
	return nil
}

// unreachable reports whether err means the daemon went away.
func unreachable(err error) bool {
	return errors.Is(err, tapclient.ErrUnreachable) || errors.Is(err, tapclient.ErrClosed) || errors.Is(err, tapsock.ErrClosed)
}

func (a *Adapter) subscribe(ctx context.Context, _ *mcp.CallToolRequest, in SubscribeArgs) (*mcp.CallToolResult, SubscribeResult, error) {
	if err := a.daemon(ctx); err != nil {
		return nil, SubscribeResult{}, err
	}
	sub, err := a.sess.Subscribe(ctx, tapclient.Key{Repo: in.Repo, SHA: in.SHA, PR: in.PR, Workflow: in.Workflow},
		tapclient.SubOptions{TTLMinutes: in.TTLMinutes})
	switch {
	case err == nil:
	case unreachable(err):
		return nil, SubscribeResult{}, errNoDaemon
	case errors.Is(err, tapclient.ErrUnexpectedReply):
		// The error text is fixed so nothing from the daemon's line
		// reaches the model.
		return nil, SubscribeResult{}, errors.New("subscribe failed: gh-run-tap serve sent an unexpected reply")
	default:
		return nil, SubscribeResult{}, fmt.Errorf("subscribe refused: %s", errText(err))
	}

	now := a.opts.Now()
	out := SubscribeResult{SubID: sub.ID, ExpiresAt: sub.ExpiresAt, Replayed: []RunState{}, Note: event.Sanitize(sub.Note, lineCap)}
	for _, e := range sub.Replays {
		out.Replayed = append(out.Replayed, tapclient.State(e, now, false))
	}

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
	if err := a.daemon(ctx); err != nil {
		return nil, UnsubscribeResult{}, err
	}
	removed, _ := a.sess.Unsubscribe(ctx, in.SubID)
	return nil, UnsubscribeResult{Removed: removed}, nil
}

func (a *Adapter) list(ctx context.Context, _ *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, ListResult, error) {
	if err := a.daemon(ctx); err != nil {
		return nil, ListResult{}, err
	}
	st, subs, err := a.sess.List(ctx)
	if err != nil {
		if unreachable(err) {
			return nil, ListResult{}, errNoDaemon
		}
		return nil, ListResult{}, fmt.Errorf("list failed: %s", errText(err))
	}
	out := ListResult{Receiver: st, Subscriptions: []ListSub{}}
	a.mu.Lock()
	out.CanarySentAt = a.canarySentAt
	a.mu.Unlock()
	for _, si := range subs {
		out.Subscriptions = append(out.Subscriptions, ListSub{
			SubID: si.ID, Repo: si.Repo, SHA: si.SHA, PR: si.PR, Workflow: si.Workflow,
			ExpiresAt: si.ExpiresAt, Runs: si.Runs,
		})
	}
	return nil, out, nil
}

func (a *Adapter) wait(ctx context.Context, _ *mcp.CallToolRequest, in WaitArgs) (*mcp.CallToolResult, WaitResult, error) {
	select {
	case a.waits <- struct{}{}:
		defer func() { <-a.waits }()
	default:
		return nil, WaitResult{}, fmt.Errorf("at most %d wait calls run at once in this session; let one return first", maxWaits)
	}
	if err := a.daemon(ctx); err != nil {
		return nil, WaitResult{}, err
	}
	res, err := tapclient.Wait(ctx, a.sess, tapclient.WaitRequest{
		Key:     tapclient.Key{Repo: in.Repo, SHA: in.SHA, PR: in.PR, Workflow: in.Workflow},
		Until:   in.Until,
		Timeout: time.Duration(in.TimeoutSeconds) * time.Second,
		After:   in.After,
		Settle:  a.opts.Settle,
	})
	switch {
	case err == nil:
	case errors.Is(err, tapclient.ErrBadKey), errors.Is(err, tapclient.ErrBadWait), errors.Is(err, tapclient.ErrBadCursor):
		// These texts are fixed in tapclient; nothing caller-written is
		// echoed.
		return nil, WaitResult{}, err
	case unreachable(err):
		return nil, WaitResult{}, errNoDaemon
	case errors.Is(err, tapclient.ErrUnexpectedReply):
		return nil, WaitResult{}, errors.New("wait failed: gh-run-tap serve sent an unexpected reply")
	default:
		return nil, WaitResult{}, fmt.Errorf("wait refused: %s", errText(err))
	}
	a.log.Info("wait returned", "outcome", res.Outcome, "reason", res.Reason, "runs", len(res.Runs), "waited_seconds", res.WaitedSeconds)
	return nil, res, nil
}
