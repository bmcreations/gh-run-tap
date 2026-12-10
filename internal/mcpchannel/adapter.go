// Package mcpchannel is Adapter 1 of spec section 5: a stdio MCP server
// that turns daemon socket events into Claude Code channel messages. The
// daemon link (reconnect, re-subscribe, replay dedupe) lives in
// internal/tapclient; this package keeps the MCP concerns: tools, channel
// notifications and the canary.
package mcpchannel

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/tapclient"
)

// Reconnect backoff from spec section 9.
const (
	BackoffBase = tapclient.BackoffBase
	BackoffMax  = tapclient.BackoffMax
)

// metaValueCap bounds every channel meta value after sanitizing.
const metaValueCap = tapclient.ValueCap

// lineCap bounds the channel content line. A line is at most about 340
// characters (spec section 9).
const lineCap = tapclient.LineCap

// maxWaits is how many wait calls run at once per session (Slice 2 spec
// section 5.2).
const maxWaits = 4

// protocolVersions stops below 2026-07-28: Claude Code registers no channel
// on a server that negotiated it.
var protocolVersions = []string{"2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"}

// Options configures an Adapter.
type Options struct {
	SocketPath  string
	Version     string
	Logger      *slog.Logger
	Now         func() time.Time
	BackoffBase time.Duration
	BackoffMax  time.Duration
	// Settle overrides the wait settle window. Tests only.
	Settle time.Duration
}

// Adapter is one MCP session's link to the daemon.
type Adapter struct {
	opts   Options
	log    *slog.Logger
	tr     *transport
	server *mcp.Server
	sess   *tapclient.Session
	waits  chan struct{}

	mu           sync.Mutex
	canaryID     string
	canarySentAt *time.Time
}

// New builds an adapter and its MCP server.
func New(opts Options) *Adapter {
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Version == "" {
		opts.Version = "dev"
	}
	a := &Adapter{
		opts:  opts,
		log:   opts.Logger,
		waits: make(chan struct{}, maxWaits),
	}
	a.sess = tapclient.New(tapclient.Options{
		SocketPath:  opts.SocketPath,
		Handler:     channelHandler{a},
		Logger:      opts.Logger,
		Now:         opts.Now,
		BackoffBase: opts.BackoffBase,
		BackoffMax:  opts.BackoffMax,
	})
	a.server = mcp.NewServer(&mcp.Implementation{Name: "gh-run-tap", Version: opts.Version}, &mcp.ServerOptions{
		Instructions: instructions,
		// Tools stays nil so the SDK infers it from the tools added below.
		// No claude/channel/permission: this server relays no permission
		// prompts.
		Capabilities: &mcp.ServerCapabilities{
			Experimental: map[string]any{channelCapability: map[string]any{}},
		},
		SupportedProtocolVersions: protocolVersions,
	})
	a.addTools()
	return a
}

// Server returns the MCP server.
func (a *Adapter) Server() *mcp.Server { return a.server }

// Run connects to the daemon in the background and serves MCP on t until
// the client disconnects or ctx ends.
func (a *Adapter) Run(ctx context.Context, t mcp.Transport) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	wrapped := a.Wrap(t)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		a.sess.Run(ctx)
	}()
	err := a.server.Run(ctx, wrapped)
	cancel()
	wg.Wait()
	return err
}

// Wrap returns t wrapped so the adapter can send channel notifications on
// the connection it produces. Run calls it; tests that drive the server
// directly call it themselves.
func (a *Adapter) Wrap(t mcp.Transport) mcp.Transport {
	a.tr = &transport{Transport: t}
	return a.tr
}

func nextBackoff(d, max time.Duration) time.Duration { return tapclient.NextBackoff(d, max) }

// errNoDaemon is what every tool returns while the socket is unreachable.
var errNoDaemon = errors.New("the gh-run-tap daemon is not running or its socket is unreachable; run `gh-run-tap setup` in a terminal, or start it with `gh-run-tap serve`")

// channelHandler turns the session's public subscriptions into channel
// messages.
type channelHandler struct{ a *Adapter }

func (h channelHandler) Run(e *event.Event, subs []string, replay bool) {
	h.a.push(context.Background(), e.Line, runMeta(e, subs[0], replay))
}

func (h channelHandler) Gap(dropped int) {
	if dropped == 0 {
		h.a.push(context.Background(), "gh-run-tap lost its connection to the daemon and reconnected. Run events may have been missed; call list for current state.",
			map[string]string{"kind": "gap"})
		return
	}
	h.a.push(context.Background(), fmt.Sprintf("gh-run-tap fell behind and dropped %d run events for this session; call list for current state.", dropped),
		map[string]string{"kind": "gap", "dropped": strconv.Itoa(dropped)})
}

// Expired and Down send nothing: the session already dropped an expired
// subscription, and a reconnect reports its own gap.
func (channelHandler) Expired(string) {}
func (channelHandler) Down()          {}

// runMeta builds the attributes of a kind="run" message (spec section 5).
// title is never included.
func runMeta(e *event.Event, subID string, replay bool) map[string]string {
	m := map[string]string{
		"kind":       "run",
		"repo":       e.Repo,
		"run_id":     strconv.FormatInt(e.RunID, 10),
		"attempt":    strconv.FormatInt(e.Attempt, 10),
		"action":     e.Action,
		"status":     e.Status,
		"sha":        e.SHA,
		"updated_at": e.UpdatedAt.UTC().Format(time.RFC3339),
		"sub_id":     subID,
	}
	if e.Conclusion != nil {
		m["conclusion"] = *e.Conclusion
	}
	if e.Branch != nil {
		m["branch"] = *e.Branch
	}
	if replay {
		m["replay"] = "true"
	}
	if e.StuckS > 0 {
		m["stuck_s"] = strconv.FormatInt(e.StuckS, 10)
		if e.PolledAt != nil {
			m["polled_at"] = e.PolledAt.UTC().Format(time.RFC3339)
		}
	}
	return m
}

// push sends one channel message. Every meta value and the content go
// through the untrusted-text rule (spec section 4.4), whatever the daemon
// already did. Keys outside [A-Za-z0-9_] are dropped, since Claude Code
// drops them silently.
func (a *Adapter) push(ctx context.Context, content string, meta map[string]string) {
	content, meta = clean(content, meta)
	if a.tr == nil {
		return
	}
	if err := a.tr.notify(ctx, content, meta); err != nil {
		a.log.Debug("channel message not sent", "kind", meta["kind"], "err", err.Error())
	}
}

func clean(content string, meta map[string]string) (string, map[string]string) {
	out := make(map[string]string, len(meta))
	for k, v := range meta {
		if !validKey(k) {
			continue
		}
		out[k] = event.Sanitize(v, metaValueCap)
	}
	return event.Sanitize(content, lineCap), out
}

func validKey(k string) bool {
	if k == "" {
		return false
	}
	for _, r := range k {
		if !(r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9') {
			return false
		}
	}
	return true
}

func newCanaryID() string {
	var b [8]byte
	rand.Read(b[:])
	return "c" + hex.EncodeToString(b[:])
}

func errText(err error) string { return tapclient.ErrText(err) }
