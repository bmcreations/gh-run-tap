// Package tapclient is the shared client loop of the Slice 2 spec section
// 3: it owns everything between a tapsock.Client and an adapter. It dials
// and reconnects, keeps local subscription ids stable across reconnects,
// re-sends subscriptions with their original expiry, dedupes replays, and
// projects events to the agent-facing RunState. It does not import the MCP
// SDK.
package tapclient

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/tapsock"
)

// Defaults from spec section 9 and Slice 2 spec section 10.
const (
	BackoffBase    = time.Second
	BackoffMax     = 30 * time.Second
	RequestTimeout = 5 * time.Second
	// MarkMax bounds the last-state map. It matches the daemon's run cache.
	MarkMax = hub.RunMax
)

// Errors a Session returns. A daemon error line is a *tapsock.ReplyError.
var (
	// ErrUnreachable: the daemon socket could not be dialed.
	ErrUnreachable = errors.New("the gh-run-tap daemon is not running or its socket is unreachable")
	// ErrUnexpectedReply: the daemon answered subscribe with something
	// other than an ok carrying a sub_id.
	ErrUnexpectedReply = errors.New("the daemon sent an unexpected reply")
	// ErrClosed: the session's Run has ended.
	ErrClosed = errors.New("tapclient: session closed")
)

// Handler receives what the session's public subscriptions deliver. The
// session serializes every call, so a Handler need not be safe for
// concurrent use. A Handler must not call Session methods, and should not
// block: a blocked Handler stalls the socket reader (Slice 2 spec section
// 3, rule 2).
type Handler interface {
	// Run is one run state. subs are local ids, oldest first.
	Run(e *event.Event, subs []string, replay bool)
	// Gap: 0 means reconnected; n means the daemon dropped n events.
	Gap(dropped int)
	Expired(sub string)
	// Down: the connection was lost; Gap(0) follows on recovery.
	Down()
}

// Sink receives what one private subscription delivers. Calls are
// serialized with the Handler's and must not block.
type Sink interface {
	Run(e *event.Event, replay bool)
	Gap(dropped int)
	Expired()
	Down()
}

// Options configures a Session.
type Options struct {
	SocketPath     string
	Handler        Handler
	Logger         *slog.Logger
	Now            func() time.Time
	BackoffBase    time.Duration
	BackoffMax     time.Duration
	RequestTimeout time.Duration
}

// SubOptions are a subscription's options. TTLMinutes 0 takes the daemon's
// default. A subscription with a Sink is private: its events go to the
// sink only, and it is left out of a Handler's subs and of List.
type SubOptions struct {
	TTLMinutes int
	Sink       Sink
}

// Sub is the result of Subscribe.
type Sub struct {
	ID        string
	ExpiresAt time.Time
	// Replays are the daemon's cached states for the key, oldest first,
	// already marked as seen.
	Replays []*event.Event
	Note    string
}

// SubInfo is one public subscription in a List result, with the runs it
// matches now. Its strings are sanitized.
type SubInfo struct {
	ID        string
	Repo      string
	SHA       string
	PR        int64
	Workflow  string
	ExpiresAt time.Time
	Runs      []RunState
}

// Session is one connection to the daemon, kept up across restarts.
type Session struct {
	opts Options
	log  *slog.Logger
	h    Handler

	connMu sync.Mutex // serializes dialing and re-subscribing
	kick   chan struct{}
	hmu    sync.Mutex // serializes Handler and Sink calls

	mu            sync.Mutex
	client        *tapsock.Client
	closed        bool
	connectedOnce bool
	nextID        int
	subs          map[string]*sub   // local id -> sub
	byDaemon      map[string]string // daemon id -> local id
	marks         map[string]seenMark
	markOrder     []string
}

// sub is one subscription. Its local id stays the same across reconnects;
// daemonID changes.
type sub struct {
	id        string
	n         int
	req       tapsock.Request
	daemonID  string
	expiresAt time.Time
	sink      Sink
}

// New builds a session. Run keeps it connected.
func New(opts Options) *Session {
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
	if opts.RequestTimeout <= 0 {
		opts.RequestTimeout = RequestTimeout
	}
	h := opts.Handler
	if h == nil {
		h = nopHandler{}
	}
	return &Session{
		opts:     opts,
		log:      opts.Logger,
		h:        h,
		kick:     make(chan struct{}, 1),
		subs:     map[string]*sub{},
		byDaemon: map[string]string{},
		marks:    map[string]seenMark{},
	}
}

type nopHandler struct{}

func (nopHandler) Run(*event.Event, []string, bool) {}
func (nopHandler) Gap(int)                          {}
func (nopHandler) Expired(string)                   {}
func (nopHandler) Down()                            {}

// NextBackoff doubles d, capped at max.
func NextBackoff(d, max time.Duration) time.Duration {
	if d *= 2; d > max {
		return max
	}
	return d
}

// Run connects and reconnects with backoff until ctx ends, then closes the
// connection. A session is not reused after Run returns.
func (s *Session) Run(ctx context.Context) {
	defer s.close()
	backoff := s.opts.BackoffBase
	for {
		c, err := s.connect()
		if err == nil {
			backoff = s.opts.BackoffBase
			select {
			case <-c.Done():
				continue
			case <-ctx.Done():
				return
			}
		}
		if ctx.Err() != nil || errors.Is(err, ErrClosed) {
			return
		}
		s.log.Debug("daemon not reachable", "retry_in", backoff.String())
		t := time.NewTimer(backoff)
		select {
		case <-t.C:
		case <-s.kick:
			t.Stop()
		case <-ctx.Done():
			t.Stop()
			return
		}
		backoff = NextBackoff(backoff, s.opts.BackoffMax)
	}
}

func (s *Session) close() {
	s.mu.Lock()
	s.closed = true
	c := s.client
	s.mu.Unlock()
	if c != nil {
		// No wait on c.Done: a Handler blocked on its own output keeps the
		// reader blocked too.
		c.Close()
	}
}

// Connect dials the daemon unless a connection is up. It returns an error
// wrapping ErrUnreachable when the socket cannot be reached, and the
// daemon's *tapsock.ReplyError when it refuses the connection.
func (s *Session) Connect(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := s.connect()
	return err
}

// Connected reports whether a connection is up.
func (s *Session) Connected() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.client != nil && !done(s.client)
}

func done(c *tapsock.Client) bool {
	select {
	case <-c.Done():
		return true
	default:
		return false
	}
}

func (s *Session) current() *tapsock.Client {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.client != nil && !done(s.client) {
		return s.client
	}
	return nil
}

// emit runs f with Handler and Sink calls serialized.
func (s *Session) emit(f func()) {
	s.hmu.Lock()
	defer s.hmu.Unlock()
	f()
}

// connect returns the live connection, dialing if there is none. After a
// reconnect it reports one gap, re-sends each subscription with its
// original expiry, drops the expired and refused ones, and passes on
// replayed states newer than the marks. Every socket request runs under
// its own deadline, never a caller's context.
func (s *Session) connect() (*tapsock.Client, error) {
	s.connMu.Lock()
	defer s.connMu.Unlock()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, ErrClosed
	}
	if c := s.client; c != nil && !done(c) {
		s.mu.Unlock()
		return c, nil
	}
	s.mu.Unlock()

	dctx, cancel := context.WithTimeout(context.Background(), s.opts.RequestTimeout)
	c, err := tapsock.Dial(dctx, s.opts.SocketPath)
	cancel()
	if err != nil {
		var re *tapsock.ReplyError
		if errors.As(err, &re) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %w", ErrUnreachable, err)
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		c.Close()
		return nil, ErrClosed
	}
	reconnect := s.connectedOnce
	s.connectedOnce = true
	s.byDaemon = map[string]string{}
	subs := make([]*sub, 0, len(s.subs))
	public := false
	for _, sb := range s.subs {
		sb.daemonID = ""
		subs = append(subs, sb)
		public = public || sb.sink == nil
	}
	s.client = c
	s.mu.Unlock()
	sort.Slice(subs, func(i, j int) bool { return subs[i].n < subs[j].n })

	go s.pump(c)
	if !reconnect {
		return c, nil
	}
	s.log.Info("reconnected to daemon", "subscriptions", len(subs))
	s.emit(func() {
		if public {
			s.h.Gap(0)
		}
		for _, sb := range subs {
			if sb.sink != nil {
				sb.sink.Gap(0)
			}
		}
	})

	now := s.opts.Now()
	var replays []*event.Event
	for _, sb := range subs {
		if !now.Before(sb.expiresAt) {
			s.expire(sb, "expired before the reconnect")
			continue
		}
		req := sb.req
		exp := sb.expiresAt
		req.ExpiresAt = &exp
		req.TTLMinutes = 0
		orphan := ""
		rctx, cancel := context.WithTimeout(context.Background(), s.opts.RequestTimeout)
		r, err := c.Do(rctx, req, func(r *tapsock.Reply) {
			if !s.mapDaemon(sb, r.SubID) {
				orphan = r.SubID
			}
		})
		cancel()
		var re *tapsock.ReplyError
		switch {
		case errors.As(err, &re):
			s.log.Warn("daemon refused a re-sent subscription", "sub_id", sb.id, "code", re.Code)
			s.expire(sb, "refused")
			continue
		case err != nil:
			return nil, err
		}
		if orphan != "" {
			// Unsubscribed while the re-send was in flight.
			s.unsubscribeDaemon(c, orphan)
			continue
		}
		replays = append(replays, r.Replays...)
	}
	for _, e := range replays {
		s.deliver(e, true)
	}
	return c, nil
}

// expire removes sb and reports it as expired to its owner.
func (s *Session) expire(sb *sub, why string) {
	if s.removeSub(sb.id) == nil {
		return
	}
	s.log.Debug("subscription ended", "sub_id", sb.id, "why", why)
	s.emit(func() {
		if sb.sink != nil {
			sb.sink.Expired()
		} else {
			s.h.Expired(sb.id)
		}
	})
}

// mapDaemon records daemonID for sb. It reports false when sb is gone.
func (s *Session) mapDaemon(sb *sub, daemonID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.subs[sb.id] != sb || daemonID == "" {
		return false
	}
	sb.daemonID = daemonID
	s.byDaemon[daemonID] = sb.id
	return true
}

func (s *Session) removeSub(id string) *sub {
	s.mu.Lock()
	defer s.mu.Unlock()
	sb, ok := s.subs[id]
	if !ok {
		return nil
	}
	delete(s.subs, id)
	if sb.daemonID != "" {
		delete(s.byDaemon, sb.daemonID)
	}
	return sb
}

// pump hands the daemon's unsolicited lines on until the connection ends.
// It always drains Messages (Slice 2 spec section 3, rule 2).
func (s *Session) pump(c *tapsock.Client) {
	for m := range c.Messages() {
		switch m.Type {
		case tapsock.TypeEvent:
			s.deliver(m.Event, false)
		case tapsock.TypeGap:
			s.mu.Lock()
			var sinks []Sink
			public := false
			for _, sb := range s.subs {
				if sb.sink != nil {
					sinks = append(sinks, sb.sink)
				} else {
					public = true
				}
			}
			s.mu.Unlock()
			n := m.Dropped
			s.emit(func() {
				if public {
					s.h.Gap(n)
				}
				for _, k := range sinks {
					k.Gap(n)
				}
			})
		case tapsock.TypeExpired:
			s.mu.Lock()
			id, ok := s.byDaemon[m.SubID]
			sb := s.subs[id]
			s.mu.Unlock()
			if ok && sb != nil {
				s.expire(sb, "expired")
			}
		}
	}
	s.mu.Lock()
	if s.client == c {
		s.client = nil
	}
	closed := s.closed
	var sinks []Sink
	public := false
	for _, sb := range s.subs {
		if sb.sink != nil {
			sinks = append(sinks, sb.sink)
		} else {
			public = true
		}
	}
	s.mu.Unlock()
	if !closed {
		s.emit(func() {
			if public {
				s.h.Down()
			}
			for _, k := range sinks {
				k.Down()
			}
		})
	}
	select {
	case s.kick <- struct{}{}:
	default:
	}
}

// deliver passes one run state on. A state learned by replay after a
// reconnect reaches the Handler only when strictly newer than the mark.
// Private sinks get every state for their subscription and dedupe on their
// own side, so two sinks on one run never starve each other.
func (s *Session) deliver(e *event.Event, replay bool) {
	s.mu.Lock()
	var pub []*sub
	var sinks []Sink
	for _, d := range e.SubIDs {
		id, ok := s.byDaemon[d]
		if !ok {
			continue
		}
		sb := s.subs[id]
		if sb.sink != nil {
			sinks = append(sinks, sb.sink)
		} else {
			pub = append(pub, sb)
		}
	}
	toHandler := len(pub) > 0
	if toHandler {
		key, mark, stuck := runKey(e), markOf(e), e.StuckS > 0
		if prev, seen := s.marks[key]; replay && seen && !prev.passes(mark, stuck) {
			toHandler = false
		} else {
			s.markLocked(key, mark, stuck)
		}
	}
	s.mu.Unlock()
	if !toHandler && len(sinks) == 0 {
		return
	}
	sort.Slice(pub, func(i, j int) bool { return pub[i].n < pub[j].n })
	ids := make([]string, len(pub))
	for i, sb := range pub {
		ids[i] = sb.id
	}
	s.emit(func() {
		if toHandler {
			s.h.Run(e, ids, replay)
		}
		for _, k := range sinks {
			k.Run(e, replay)
		}
	})
}

// seenMark is the last state the session passed on for a run, and
// whether it passed that state on as stuck (slice 4 spec section 5.4).
type seenMark struct {
	mark  runMark
	stuck bool
}

// passes reports whether a replay of mark, stuck or not, is news: a newer
// state, or the same state stuck when it was not yet passed on as stuck.
func (p seenMark) passes(mark runMark, stuck bool) bool {
	if p.mark.less(mark) {
		return true
	}
	return stuck && !p.stuck && p.mark == mark
}

// markLocked records mark as the last state seen for the run, unless a
// newer one is already recorded. A stuck delivery of the recorded state
// sets its stuck flag; a newer state starts with its own. s.mu must be
// held.
func (s *Session) markLocked(key string, mark runMark, stuck bool) {
	prev, seen := s.marks[key]
	if !seen {
		s.markOrder = append(s.markOrder, key)
		if len(s.markOrder) > MarkMax {
			delete(s.marks, s.markOrder[0])
			s.markOrder = s.markOrder[1:]
		}
	}
	switch {
	case !seen || prev.mark.less(mark):
		s.marks[key] = seenMark{mark, stuck}
	case prev.mark == mark && stuck:
		prev.stuck = true
		s.marks[key] = prev
	}
}

type doResult struct {
	r   tapsock.Reply
	err error
}

// do runs req on c under the session's own deadline, so a caller that
// leaves early never closes the connection. The caller gets ctx.Err(); the
// request still completes in the background.
func (s *Session) do(ctx context.Context, c *tapsock.Client, req tapsock.Request, hook func(*tapsock.Reply)) <-chan doResult {
	ch := make(chan doResult, 1)
	go func() {
		rctx, cancel := context.WithTimeout(context.Background(), s.opts.RequestTimeout)
		defer cancel()
		r, err := c.Do(rctx, req, hook)
		ch <- doResult{r, err}
	}()
	return ch
}

// Subscribe adds a subscription. With o.Sink set it is private. When ctx
// ends before the reply, Subscribe returns ctx.Err() and the session
// removes the subscription once the reply lands.
func (s *Session) Subscribe(ctx context.Context, k Key, o SubOptions) (Sub, error) {
	if err := ctx.Err(); err != nil {
		return Sub{}, err
	}
	c, err := s.connect()
	if err != nil {
		return Sub{}, err
	}
	req := tapsock.Request{
		Op: "subscribe", Repo: k.Repo, SHA: k.SHA, PR: k.PR,
		Workflow: k.Workflow, TTLMinutes: o.TTLMinutes,
	}
	var made *sub
	ch := s.do(ctx, c, req, func(r *tapsock.Reply) {
		// Runs on the reader before any later line, so an event for this
		// subscription finds its mapping (rule 1).
		if r.SubID == "" {
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		s.nextID++
		sb := &sub{id: "s" + strconv.Itoa(s.nextID), n: s.nextID, req: req, daemonID: r.SubID, sink: o.Sink}
		if r.ExpiresAt != nil {
			sb.expiresAt = *r.ExpiresAt
		}
		s.subs[sb.id] = sb
		s.byDaemon[r.SubID] = sb.id
		if sb.sink == nil {
			// The session has now seen these states, so a replay after
			// a reconnect must not pass them on again.
			for _, e := range r.Replays {
				s.markLocked(runKey(e), markOf(e), e.StuckS > 0)
			}
		}
		made = sb
	})
	var res doResult
	select {
	case res = <-ch:
	case <-ctx.Done():
		go func() {
			res := <-ch
			if res.err == nil && made != nil {
				s.unsubscribe(made.id)
			}
		}()
		return Sub{}, ctx.Err()
	}
	if res.err != nil {
		if errors.Is(res.err, tapsock.ErrClosed) {
			return Sub{}, fmt.Errorf("%w: %w", ErrUnreachable, res.err)
		}
		return Sub{}, res.err
	}
	if made == nil {
		s.log.Warn("daemon sent an unexpected reply to subscribe", "type", event.Sanitize(res.r.Type, 40))
		return Sub{}, ErrUnexpectedReply
	}
	return Sub{ID: made.id, ExpiresAt: made.expiresAt, Replays: res.r.Replays, Note: res.r.Note}, nil
}

// Unsubscribe removes a subscription by local id. It reports false for an
// unknown id. The local record goes at once; the daemon's copy is removed
// under the session's own deadline, and goes with the connection anyway
// if that is down.
func (s *Session) Unsubscribe(ctx context.Context, id string) (bool, error) {
	sb := s.removeSub(id)
	if sb == nil {
		return false, nil
	}
	c := s.current()
	if c == nil || sb.daemonID == "" {
		return true, nil
	}
	select {
	case <-s.do(ctx, c, tapsock.Request{Op: "unsubscribe", SubID: sb.daemonID}, nil):
	case <-ctx.Done():
	}
	return true, nil
}

// unsubscribe removes id and waits for the daemon's reply.
func (s *Session) unsubscribe(id string) {
	s.Unsubscribe(context.Background(), id)
}

func (s *Session) unsubscribeDaemon(c *tapsock.Client, daemonID string) {
	<-s.do(context.Background(), c, tapsock.Request{Op: "unsubscribe", SubID: daemonID}, nil)
}

// List returns the receiver status and this session's public
// subscriptions, oldest first, with the runs each matches.
func (s *Session) List(ctx context.Context) (hub.Status, []SubInfo, error) {
	if err := ctx.Err(); err != nil {
		return hub.Status{}, nil, err
	}
	c, err := s.connect()
	if err != nil {
		return hub.Status{}, nil, err
	}
	var res doResult
	select {
	case res = <-s.do(ctx, c, tapsock.Request{Op: "list"}, nil):
	case <-ctx.Done():
		return hub.Status{}, nil, ctx.Err()
	}
	if res.err != nil {
		if errors.Is(res.err, tapsock.ErrClosed) {
			return hub.Status{}, nil, fmt.Errorf("%w: %w", ErrUnreachable, res.err)
		}
		return hub.Status{}, nil, res.err
	}
	var st hub.Status
	if res.r.Status != nil {
		st = *res.r.Status
	}
	out := []SubInfo{}
	order := map[string]int{}
	s.mu.Lock()
	for _, si := range res.r.Subscriptions {
		id, ok := s.byDaemon[si.ID]
		if !ok || s.subs[id].sink != nil {
			continue
		}
		order[id] = s.subs[id].n
		info := SubInfo{
			ID: id, Repo: event.Sanitize(si.Repo, ValueCap), SHA: event.Sanitize(si.SHA, ValueCap),
			PR: si.PR, Workflow: event.Sanitize(si.Workflow, ValueCap),
			ExpiresAt: si.ExpiresAt, Runs: []RunState{},
		}
		for _, ri := range si.Runs {
			info.Runs = append(info.Runs, FromInfo(si.Repo, ri))
		}
		out = append(out, info)
	}
	s.mu.Unlock()
	sort.SliceStable(out, func(i, j int) bool { return order[out[i].ID] < order[out[j].ID] })
	return st, out, nil
}

// ErrText is an error as fixed or sanitized text, safe to show an agent.
func ErrText(err error) string {
	var re *tapsock.ReplyError
	if errors.As(err, &re) {
		return event.Sanitize(strings.TrimSpace(re.Code+": "+re.Message), LineCap)
	}
	return event.Sanitize(err.Error(), LineCap)
}
