// Package t3adapter forwards one key's run states to a T3 Code thread by
// running `t3 thread send` (Slice 2 spec section 6). It never handles a T3
// credential: the t3 command keeps its own, and the message goes on stdin
// with a fixed argv and no shell. It does not import the MCP SDK.
package t3adapter

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
	"github.com/bmcreations/gh-run-tap/internal/tapclient"
)

// Defaults (Slice 2 spec section 10).
const (
	Window       = 10 * time.Second
	Burst        = 3
	Refill       = 60 * time.Second
	MaxMessages  = 20
	MessagesMax  = 200
	PendingRuns  = 64
	SendTimeout  = 15 * time.Second
	KillGrace    = 2 * time.Second
	RetryBase    = 5 * time.Second
	RetryMax     = 5 * time.Minute
	MaxFailures  = 10
	ThreadMaxLen = 256
	TTLDefault   = 1440
	TTLMax       = 10080
)

// Exit codes (Slice 2 spec section 7).
const (
	ExitOK          = 0
	ExitError       = 1
	ExitUsage       = 2
	ExitUnreachable = 3
	ExitStopped     = 5
	ExitInterrupted = 130
)

// SecretEnv is left out of the child's environment.
const SecretEnv = "GH_RUN_TAP_SECRET"

// Config is one adapter run. The zero value of each tunable takes its
// default.
type Config struct {
	Thread      string
	Key         tapclient.Key
	BaseDir     string
	AllStates   bool
	MaxMessages int
	// TTLMinutes is the subscription TTL sent to the daemon. TTL is the
	// local expiry timer, TTLMinutes minutes unless set.
	TTLMinutes int
	TTL        time.Duration
	DryRun     bool
	// Stdout receives --dry-run messages.
	Stdout     io.Writer
	SocketPath string
	// T3 is the resolved t3 executable. Unused with DryRun.
	T3 string
	// Env is the environment the child starts from, os.Environ() when
	// nil. SecretEnv is always removed.
	Env    []string
	Logger *slog.Logger
	Clock  Clock

	// Session options. Tests point Now at the test hub's clock.
	SessionNow     func() time.Time
	SessionBackoff time.Duration

	Window, Refill, SendTimeout, KillGrace, RetryBase, RetryMax time.Duration
	Burst, PendingRuns, MaxFailures                             int

	// onIdle, when set, is called with the adapter's state each time it
	// blocks. Tests use it to step the fake clock.
	onIdle func(Stats)
}

// Stats is the adapter's state at a quiet point.
type Stats struct {
	Pending, Sent, Failures, Tokens int
	Dropped                         int
	// Seen counts states taken from the session after Subscribe.
	Seen int
}

// msgUnreachable is logged when the daemon cannot be reached at connect or
// subscribe.
const msgUnreachable = "daemon unreachable; run gh-run-tap setup, or start it with gh-run-tap serve"

// ValidThread checks a thread id: 1 to 256 printable ASCII bytes, no
// whitespace, no leading '-'.
func ValidThread(id string) error {
	if id == "" {
		return errors.New("a thread id is required: pass --thread or set GH_RUN_TAP_T3_THREAD")
	}
	if len(id) > ThreadMaxLen {
		return fmt.Errorf("the thread id is longer than %d bytes", ThreadMaxLen)
	}
	if id[0] == '-' {
		return errors.New("the thread id must not start with '-'")
	}
	for i := 0; i < len(id); i++ {
		if id[i] < 0x21 || id[i] > 0x7e {
			return errors.New("the thread id must be printable ASCII with no whitespace")
		}
	}
	return nil
}

// Validate checks c and applies defaults.
func (c Config) Validate() (Config, error) {
	if err := ValidThread(c.Thread); err != nil {
		return c, err
	}
	if err := c.Key.Validate(); err != nil {
		return c, err
	}
	if c.BaseDir != "" && strings.HasPrefix(c.BaseDir, "-") {
		return c, errors.New("--base-dir must not start with '-'")
	}
	if c.MaxMessages == 0 {
		c.MaxMessages = MaxMessages
	}
	if c.MaxMessages < 1 || c.MaxMessages > MessagesMax {
		return c, fmt.Errorf("--max-messages must be 1 to %d", MessagesMax)
	}
	if c.TTLMinutes < 1 || c.TTLMinutes > TTLMax {
		return c, fmt.Errorf("--ttl-minutes must be 1 to %d", TTLMax)
	}
	if c.TTL <= 0 {
		c.TTL = time.Duration(c.TTLMinutes) * time.Minute
	}
	if !c.DryRun && c.T3 == "" {
		return c, errors.New("no t3 executable")
	}
	def := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	def(&c.Window, Window)
	def(&c.Refill, Refill)
	def(&c.SendTimeout, SendTimeout)
	def(&c.KillGrace, KillGrace)
	def(&c.RetryBase, RetryBase)
	def(&c.RetryMax, RetryMax)
	defN := func(n *int, v int) {
		if *n <= 0 {
			*n = v
		}
	}
	defN(&c.Burst, Burst)
	defN(&c.PendingRuns, PendingRuns)
	defN(&c.MaxFailures, MaxFailures)
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
	if c.Clock == nil {
		c.Clock = realClock{}
	}
	if c.Stdout == nil {
		c.Stdout = io.Discard
	}
	if c.Env == nil {
		c.Env = os.Environ()
	}
	c.Env = childEnv(c.Env)
	return c, nil
}

// childEnv drops SecretEnv from env.
func childEnv(env []string) []string {
	out := make([]string, 0, len(env))
	for _, kv := range env {
		if strings.HasPrefix(kv, SecretEnv+"=") {
			continue
		}
		out = append(out, kv)
	}
	return out
}

// ErrLocked: another adapter holds the lock for the same target.
var ErrLocked = errors.New("another gh-run-tap t3 is already forwarding this key to this thread")

// Lock takes the per-target flock in dir. The returned release closes it;
// the lock also goes when the process exits.
func Lock(dir, thread string, k tapclient.Key) (release func(), err error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	sum := sha256.Sum256([]byte(thread + "\x00" + k.Describe()))
	path := filepath.Join(dir, "t3-"+hex.EncodeToString(sum[:8])+".lock")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrLocked
		}
		return nil, err
	}
	return func() { f.Close() }, nil
}

// Run forwards until the subscription expires, the budget is spent, sends
// keep failing, or ctx ends. It returns the process exit code and writes
// diagnostics to the logger only.
func Run(ctx context.Context, c Config) int {
	c, err := c.Validate()
	if err != nil {
		c.logger().Error("bad configuration", "err", err.Error())
		return ExitUsage
	}
	log := c.Logger
	release, err := Lock(filepath.Dir(c.SocketPath), c.Thread, c.Key)
	if err != nil {
		log.Error("lock", "err", err.Error())
		return ExitError
	}
	defer release()
	log.Info("forwarding to T3", "thread", c.Thread, "key", c.Key.Describe(), "dry_run", c.DryRun)

	if !c.DryRun {
		if err := preflight(ctx, c); err != nil {
			if ctx.Err() != nil {
				return ExitInterrupted
			}
			log.Error("t3 preflight failed; check `t3 auth` and `t3 thread list`", "err", err.Error())
			return ExitStopped
		}
	}

	a := &adapter{cfg: c, log: log, tokens: c.Burst, forwarded: map[string]fwd{}, in: newInbox()}
	sess := tapclient.New(tapclient.Options{
		SocketPath: c.SocketPath, Handler: a.in, Logger: log,
		Now: c.SessionNow, BackoffBase: c.SessionBackoff,
	})
	if err := sess.Connect(ctx); err != nil {
		if ctx.Err() != nil {
			return ExitInterrupted
		}
		if errors.Is(err, tapclient.ErrUnreachable) {
			log.Error(msgUnreachable)
			return ExitUnreachable
		}
		log.Error("daemon refused the connection", "err", tapclient.ErrText(err))
		return ExitError
	}
	runCtx, stop := context.WithCancel(context.Background())
	ran := make(chan struct{})
	go func() {
		sess.Run(runCtx)
		close(ran)
	}()
	defer func() {
		stop()
		<-ran
	}()
	sub, err := sess.Subscribe(ctx, c.Key, tapclient.SubOptions{TTLMinutes: c.TTLMinutes})
	if err != nil {
		switch {
		case ctx.Err() != nil:
			return ExitInterrupted
		case errors.Is(err, tapclient.ErrUnreachable):
			log.Error(msgUnreachable)
			return ExitUnreachable
		default:
			log.Error("subscribe refused", "err", tapclient.ErrText(err))
			return ExitError
		}
	}
	log.Info("subscribed", "sub_id", sub.ID, "replays", len(sub.Replays))
	for _, e := range sub.Replays {
		a.merge(e, c.Clock.Now())
	}
	return a.loop(ctx, sess)
}

func (c Config) logger() *slog.Logger {
	if c.Logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return c.Logger
}

// mark is a run's state position: attempt, then action rank.
type mark struct {
	attempt int64
	rank    int
}

func (m mark) less(o mark) bool {
	return m.attempt < o.attempt || (m.attempt == o.attempt && m.rank < o.rank)
}

func markOf(e *event.Event) mark { return mark{e.Attempt, event.Rank(e.Action)} }

// fwd is the last state forwarded for a run, and whether it went out as a
// stuck notice.
type fwd struct {
	mark  mark
	stuck bool
}

// newer reports whether e is worth forwarding after s: a newer state, or
// a stuck notice for the state s holds when s was not one.
func (s fwd) newer(e *event.Event) bool {
	m := markOf(e)
	return s.mark.less(m) || (s.mark == m && e.StuckS > 0 && !s.stuck)
}

func runKey(e *event.Event) string { return e.Repo + "#" + strconv.FormatInt(e.RunID, 10) }

// inbox is the session Handler. It never blocks: it queues what arrives
// and pokes the loop.
type inbox struct {
	mu      sync.Mutex
	events  []*event.Event
	gap     bool
	expired bool
	poke    chan struct{}
}

func newInbox() *inbox { return &inbox{poke: make(chan struct{}, 1)} }

func (in *inbox) wake() {
	select {
	case in.poke <- struct{}{}:
	default:
	}
}

func (in *inbox) Run(e *event.Event, _ []string, _ bool) {
	in.mu.Lock()
	in.events = append(in.events, e)
	in.mu.Unlock()
	in.wake()
}

func (in *inbox) Gap(int) {
	in.mu.Lock()
	in.gap = true
	in.mu.Unlock()
	in.wake()
}

func (in *inbox) Down() { in.Gap(0) }

func (in *inbox) Expired(string) {
	in.mu.Lock()
	in.expired = true
	in.mu.Unlock()
	in.wake()
}

func (in *inbox) take() (evs []*event.Event, gap, expired bool) {
	in.mu.Lock()
	defer in.mu.Unlock()
	evs, gap, expired = in.events, in.gap, in.expired
	in.events, in.gap = nil, false
	return
}

type adapter struct {
	cfg Config
	log *slog.Logger
	in  *inbox

	forwarded map[string]fwd // last state forwarded per run
	pending   []*event.Event // newest state per run, oldest run first
	dropped   int            // runs pushed out of pending since the last send
	windowAt  time.Time      // when the coalescing window closes
	gap       bool

	tokens   int
	refillAt time.Time

	sent      int
	failures  int
	backoff   time.Duration
	retryAt   time.Time
	duplicate bool
	seen      int
}

// merge adds e to pending if it passes the filter and is newer than both
// what was forwarded and what is pending for its run.
//
// A stuck notice passes the filter with or without AllStates, once per run,
// attempt and state (slice 4 spec section 5.4).
func (a *adapter) merge(e *event.Event, now time.Time) {
	if !a.cfg.AllStates && e.Action != "completed" && e.StuckS == 0 {
		return
	}
	k := runKey(e)
	if f, ok := a.forwarded[k]; ok && !f.newer(e) {
		return
	}
	for i, p := range a.pending {
		if runKey(p) != k {
			continue
		}
		if (fwd{markOf(p), p.StuckS > 0}).newer(e) {
			a.pending[i] = e
		}
		return
	}
	if len(a.pending) == 0 {
		a.windowAt = now.Add(a.cfg.Window)
	}
	a.pending = append(a.pending, e)
	if len(a.pending) > a.cfg.PendingRuns {
		a.pending = a.pending[1:]
		a.dropped++
	}
}

// refill adds the tokens due by now.
func (a *adapter) refill(now time.Time) {
	for !a.refillAt.IsZero() && !now.Before(a.refillAt) {
		a.tokens++
		if a.tokens >= a.cfg.Burst {
			a.tokens = a.cfg.Burst
			a.refillAt = time.Time{}
			return
		}
		a.refillAt = a.refillAt.Add(a.cfg.Refill)
	}
}

func (a *adapter) take(now time.Time) {
	a.tokens--
	if a.refillAt.IsZero() {
		a.refillAt = now.Add(a.cfg.Refill)
	}
}

func (a *adapter) giveBack() {
	if a.tokens++; a.tokens >= a.cfg.Burst {
		a.tokens = a.cfg.Burst
		a.refillAt = time.Time{}
	}
}

func (a *adapter) ready(now time.Time) bool {
	return len(a.pending) > 0 && !now.Before(a.windowAt) && a.tokens > 0 && !now.Before(a.retryAt)
}

// nextWake is the earliest time the loop has something to do, or zero.
func (a *adapter) nextWake() time.Time {
	if len(a.pending) == 0 {
		return time.Time{}
	}
	at := a.windowAt
	if a.retryAt.After(at) {
		at = a.retryAt
	}
	if a.tokens == 0 && a.refillAt.After(at) {
		at = a.refillAt
	}
	return at
}

func (a *adapter) stats() Stats {
	return Stats{Pending: len(a.pending), Sent: a.sent, Failures: a.failures, Tokens: a.tokens, Dropped: a.dropped, Seen: a.seen}
}

func (a *adapter) loop(ctx context.Context, sess *tapclient.Session) int {
	clk := a.cfg.Clock
	expiry := clk.NewTimer(a.cfg.TTL)
	defer expiry.Stop()
	for {
		evs, gap, expired := a.in.take()
		now := clk.Now()
		a.gap = a.gap || gap
		a.seen += len(evs)
		for _, e := range evs {
			a.merge(e, now)
		}
		if expired {
			a.log.Info("subscription expired", "unsent_runs", len(a.pending))
			return ExitOK
		}
		a.refill(now)
		if a.ready(now) {
			if code, stop := a.send(ctx, now); stop {
				return code
			}
			continue
		}
		var wake <-chan time.Time
		var t Timer
		if at := a.nextWake(); !at.IsZero() {
			t = clk.NewTimer(at.Sub(now))
			wake = t.C()
		}
		if a.cfg.onIdle != nil {
			a.cfg.onIdle(a.stats())
		}
		select {
		case <-a.in.poke:
		case <-wake:
		case <-expiry.C():
			if t != nil {
				t.Stop()
			}
			if !sess.Connected() {
				a.log.Warn("subscription expired while the daemon was unreachable", "unsent_runs", len(a.pending))
				return ExitUnreachable
			}
			a.log.Info("subscription expired", "unsent_runs", len(a.pending))
			return ExitOK
		case <-ctx.Done():
			if t != nil {
				t.Stop()
			}
			a.log.Info("stopping on signal", "unsent_runs", len(a.pending))
			return ExitInterrupted
		}
		if t != nil {
			t.Stop()
		}
	}
}

// Send outcomes.
const (
	sentOK = iota
	sentTimeout
	sentFailed
	sentCancelled
	sentClosed // --dry-run stdout reader went away
)

// send delivers the pending states as one message. stop reports that the
// process should exit with code.
func (a *adapter) send(ctx context.Context, now time.Time) (code int, stop bool) {
	final := a.sent+1 >= a.cfg.MaxMessages
	msg := format(a.cfg.Key, a.pending, footers{gap: a.gap, duplicate: a.duplicate, budget: final, dropped: a.dropped})
	a.take(now)
	start := time.Now()
	res, exit := a.deliver(ctx, msg)
	took := time.Since(start).Round(time.Millisecond)

	switch res {
	case sentCancelled:
		a.log.Info("stopping on signal", "unsent_runs", len(a.pending))
		return ExitInterrupted, true
	case sentClosed:
		a.log.Info("stdout closed; stopping")
		return ExitOK, true
	case sentOK:
		a.log.Info("sent", "exit_code", 0, "runs", len(a.pending), "duration", took.String())
		for _, e := range a.pending {
			a.forwarded[runKey(e)] = fwd{markOf(e), e.StuckS > 0}
		}
		a.pending, a.dropped, a.gap, a.duplicate = nil, 0, false, false
		a.sent++
		a.failures, a.backoff, a.retryAt = 0, 0, time.Time{}
		if final {
			a.log.Info("message budget spent", "sent", a.sent)
			return ExitStopped, true
		}
		return 0, false
	case sentTimeout:
		a.log.Warn("send timed out", "duration", took.String())
		a.sent++
		a.duplicate = true
		if final {
			a.log.Info("message budget spent", "sent", a.sent)
			return ExitStopped, true
		}
	default:
		a.log.Warn("send failed", "exit_code", exit, "duration", took.String())
		a.giveBack()
	}
	a.failures++
	if a.failures >= a.cfg.MaxFailures {
		a.log.Error("sends keep failing; stopping", "failures", a.failures)
		return ExitStopped, true
	}
	if a.backoff == 0 {
		a.backoff = a.cfg.RetryBase
	} else {
		a.backoff = tapclient.NextBackoff(a.backoff, a.cfg.RetryMax)
	}
	a.retryAt = a.cfg.Clock.Now().Add(a.backoff)
	return 0, false
}

// deliver runs one send, or prints the message with DryRun.
func (a *adapter) deliver(ctx context.Context, msg string) (int, int) {
	if a.cfg.DryRun {
		if _, err := io.WriteString(a.cfg.Stdout, msg+"\n\n"); err != nil {
			if errors.Is(err, syscall.EPIPE) {
				return sentClosed, 0
			}
			a.log.Warn("stdout write failed", "err", err.Error())
			return sentFailed, -1
		}
		return sentOK, 0
	}
	args := []string{"thread", "send"}
	if a.cfg.BaseDir != "" {
		args = append(args, "--base-dir", a.cfg.BaseDir)
	}
	args = append(args, a.cfg.Thread, "-")
	return run(ctx, a.cfg, args, msg)
}

// preflight runs `t3 thread show <thread> --json` and discards its output.
func preflight(ctx context.Context, c Config) error {
	args := []string{"thread", "show"}
	if c.BaseDir != "" {
		args = append(args, "--base-dir", c.BaseDir)
	}
	args = append(args, c.Thread, "--json")
	switch res, exit := run(ctx, c, args, ""); res {
	case sentOK:
		return nil
	case sentTimeout:
		return errors.New("t3 thread show timed out")
	case sentCancelled:
		return ctx.Err()
	default:
		return fmt.Errorf("t3 thread show exited %d", exit)
	}
}

// run starts the t3 child with a fixed argv, stdin, and no shell. Its
// output is discarded. The child leads its own process group; at the
// timeout the group gets SIGTERM, and SIGKILL after the grace, so a
// grandchild does not outlive the send.
func run(ctx context.Context, c Config, args []string, stdin string) (int, int) {
	sctx, cancel := context.WithTimeout(ctx, c.SendTimeout)
	defer cancel()
	code, err := sysexec.RunGroup(sctx, sysexec.Cmd{Path: c.T3, Args: args, Stdin: []byte(stdin), Env: c.Env}, c.KillGrace)
	switch {
	case ctx.Err() != nil:
		return sentCancelled, -1
	case errors.Is(sctx.Err(), context.DeadlineExceeded):
		return sentTimeout, -1
	case err != nil:
		return sentFailed, -1
	case code != 0:
		return sentFailed, code
	}
	return sentOK, 0
}
