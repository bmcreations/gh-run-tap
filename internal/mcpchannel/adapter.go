// Package mcpchannel is Adapter 1 of spec section 5: a stdio MCP server
// that turns daemon socket events into Claude Code channel messages. It is
// a thin client of the daemon; nothing here receives webhooks.
package mcpchannel

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/tapsock"
)

// Reconnect backoff from spec section 9.
const (
	BackoffBase = time.Second
	BackoffMax  = 30 * time.Second
)

// lastMax bounds the map of last delivered state per run. It matches the
// daemon's run cache.
const lastMax = hub.RunMax

// metaValueCap bounds every channel meta value after sanitizing.
const metaValueCap = 140

// lineCap bounds the channel content line. A line is at most about 340
// characters (spec section 9).
const lineCap = 400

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
}

// Adapter is one MCP session's link to the daemon.
type Adapter struct {
	opts   Options
	log    *slog.Logger
	tr     *transport
	server *mcp.Server

	connMu sync.Mutex // serializes dialing and re-subscribing
	kick   chan struct{}

	mu            sync.Mutex
	client        *tapsock.Client
	connectedOnce bool
	nextID        int
	subs          map[string]*sub   // adapter sub id -> sub
	byDaemon      map[string]string // daemon sub id -> adapter sub id
	last          map[string]runMark
	lastOrder     []string
	canaryID      string
	canarySentAt  *time.Time
}

// sub is one subscription this session made. Its adapter id stays the same
// across daemon reconnects; daemonID changes.
type sub struct {
	id        string
	n         int
	req       tapsock.Request
	daemonID  string
	expiresAt time.Time
}

// runMark is the last state delivered for a run.
type runMark struct {
	attempt int64
	rank    int
}

func (m runMark) less(o runMark) bool {
	return m.attempt < o.attempt || (m.attempt == o.attempt && m.rank < o.rank)
}

// New builds an adapter and its MCP server.
func New(opts Options) *Adapter {
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.BackoffBase <= 0 {
		opts.BackoffBase = BackoffBase
	}
	if opts.BackoffMax <= 0 {
		opts.BackoffMax = BackoffMax
	}
	if opts.Version == "" {
		opts.Version = "dev"
	}
	a := &Adapter{
		opts:     opts,
		log:      opts.Logger,
		kick:     make(chan struct{}, 1),
		subs:     map[string]*sub{},
		byDaemon: map[string]string{},
		last:     map[string]runMark{},
	}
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
		a.maintain(ctx)
	}()
	err := a.server.Run(ctx, wrapped)
	cancel()
	a.mu.Lock()
	c := a.client
	a.mu.Unlock()
	if c != nil {
		c.Close()
	}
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

// maintain keeps a connection to the daemon, retrying with backoff from
// BackoffBase doubling to BackoffMax.
func (a *Adapter) maintain(ctx context.Context) {
	backoff := a.opts.BackoffBase
	for {
		c, err := a.connect(ctx)
		if err == nil {
			backoff = a.opts.BackoffBase
			select {
			case <-c.Done():
				continue
			case <-ctx.Done():
				return
			}
		}
		if ctx.Err() != nil {
			return
		}
		a.log.Debug("daemon not reachable", "retry_in", backoff.String())
		t := time.NewTimer(backoff)
		select {
		case <-t.C:
		case <-a.kick:
			t.Stop()
		case <-ctx.Done():
			t.Stop()
			return
		}
		backoff = nextBackoff(backoff, a.opts.BackoffMax)
	}
}

func nextBackoff(d, max time.Duration) time.Duration {
	if d *= 2; d > max {
		return max
	}
	return d
}

func done(c *tapsock.Client) bool {
	select {
	case <-c.Done():
		return true
	default:
		return false
	}
}

// errNoDaemon is what every tool returns while the socket is unreachable.
var errNoDaemon = errors.New("the gh-run-tap daemon is not running or its socket is unreachable; start it with `gh-run-tap serve`")

// connect returns the live daemon connection, dialing if there is none.
// After a reconnect it re-sends this session's subscriptions with their
// original expiry, pushes one gap message and pushes replayed states that
// are newer than what it last delivered.
func (a *Adapter) connect(ctx context.Context) (*tapsock.Client, error) {
	a.connMu.Lock()
	defer a.connMu.Unlock()
	a.mu.Lock()
	if c := a.client; c != nil && !done(c) {
		a.mu.Unlock()
		return c, nil
	}
	a.mu.Unlock()

	c, err := tapsock.Dial(ctx, a.opts.SocketPath)
	if err != nil {
		return nil, err
	}

	a.mu.Lock()
	reconnect := a.connectedOnce
	a.connectedOnce = true
	a.byDaemon = map[string]string{}
	subs := make([]*sub, 0, len(a.subs))
	for _, s := range a.subs {
		s.daemonID = ""
		subs = append(subs, s)
	}
	a.client = c
	a.mu.Unlock()
	sort.Slice(subs, func(i, j int) bool { return subs[i].n < subs[j].n })

	go a.pump(c)
	if !reconnect {
		return c, nil
	}
	a.log.Info("reconnected to daemon", "subscriptions", len(subs))
	if len(subs) > 0 {
		a.push(ctx, "gh-run-tap lost its connection to the daemon and reconnected. Run events may have been missed; call list for current state.",
			map[string]string{"kind": "gap"})
	}

	now := a.opts.Now()
	var replays []*event.Event
	for _, s := range subs {
		if !now.Before(s.expiresAt) {
			a.removeSub(s.id)
			continue
		}
		req := s.req
		exp := s.expiresAt
		req.ExpiresAt = &exp
		req.TTLMinutes = 0
		r, err := c.Do(ctx, req, func(r *tapsock.Reply) { a.mapDaemon(s, r.SubID) })
		var re *tapsock.ReplyError
		switch {
		case errors.As(err, &re):
			a.log.Warn("daemon refused a re-sent subscription", "sub_id", s.id, "code", re.Code)
			a.removeSub(s.id)
			continue
		case err != nil:
			return nil, err
		}
		replays = append(replays, r.Replays...)
	}
	for _, e := range replays {
		a.deliver(ctx, e, true)
	}
	return c, nil
}

func (a *Adapter) mapDaemon(s *sub, daemonID string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, ok := a.subs[s.id]; !ok {
		return
	}
	s.daemonID = daemonID
	a.byDaemon[daemonID] = s.id
}

func (a *Adapter) removeSub(id string) *sub {
	a.mu.Lock()
	defer a.mu.Unlock()
	s, ok := a.subs[id]
	if !ok {
		return nil
	}
	delete(a.subs, id)
	if s.daemonID != "" {
		delete(a.byDaemon, s.daemonID)
	}
	return s
}

// pump turns the daemon's unsolicited lines into channel messages until
// the connection ends.
func (a *Adapter) pump(c *tapsock.Client) {
	ctx := context.Background()
	for m := range c.Messages() {
		switch m.Type {
		case tapsock.TypeEvent:
			a.deliver(ctx, m.Event, false)
		case tapsock.TypeGap:
			a.push(ctx, fmt.Sprintf("gh-run-tap fell behind and dropped %d run events for this session; call list for current state.", m.Dropped),
				map[string]string{"kind": "gap", "dropped": strconv.Itoa(m.Dropped)})
		case tapsock.TypeExpired:
			a.mu.Lock()
			if id, ok := a.byDaemon[m.SubID]; ok {
				delete(a.byDaemon, m.SubID)
				delete(a.subs, id)
			}
			a.mu.Unlock()
		}
	}
	a.mu.Lock()
	if a.client == c {
		a.client = nil
	}
	a.mu.Unlock()
	select {
	case a.kick <- struct{}{}:
	default:
	}
}

// deliver pushes one run event. replay marks a state learned by replay
// after a reconnect; it is pushed only when newer than the last state this
// session delivered for the run.
func (a *Adapter) deliver(ctx context.Context, e *event.Event, replay bool) {
	key := runKey(e)
	mark := runMark{attempt: e.Attempt, rank: event.Rank(e.Action)}

	a.mu.Lock()
	subID := ""
	first := 0
	for _, d := range e.SubIDs {
		if id, ok := a.byDaemon[d]; ok {
			if n := a.subs[id].n; subID == "" || n < first {
				subID, first = id, n
			}
		}
	}
	prev, seen := a.last[key]
	if subID == "" || (replay && seen && !prev.less(mark)) {
		a.mu.Unlock()
		return
	}
	a.markLocked(key, mark)
	a.mu.Unlock()

	a.push(ctx, e.Line, runMeta(e, subID, replay))
}

func runKey(e *event.Event) string {
	return e.Repo + "#" + strconv.FormatInt(e.RunID, 10)
}

// markLocked records mark as the last state this session saw for the run,
// unless it already saw a newer one. a.mu must be held.
func (a *Adapter) markLocked(key string, mark runMark) {
	prev, seen := a.last[key]
	if !seen {
		a.lastOrder = append(a.lastOrder, key)
		if len(a.lastOrder) > lastMax {
			delete(a.last, a.lastOrder[0])
			a.lastOrder = a.lastOrder[1:]
		}
	}
	if !seen || prev.less(mark) {
		a.last[key] = mark
	}
}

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

func errText(err error) string {
	var re *tapsock.ReplyError
	if errors.As(err, &re) {
		return event.Sanitize(strings.TrimSpace(re.Code+": "+re.Message), lineCap)
	}
	return event.Sanitize(err.Error(), lineCap)
}
