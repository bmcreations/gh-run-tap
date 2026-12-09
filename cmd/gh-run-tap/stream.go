package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/tapclient"
)

// TTL bounds for stream and t3 (Slice 2 spec section 10).
const (
	ttlDefault = 1440
	ttlMax     = 10080
)

// streamMinute is a TTL minute. Tests shorten it to reach expiry.
var streamMinute = time.Minute

// streamDrain bounds the wait for the session to stop. A reconnect blocked
// on a stdout nobody reads never stops it; the process exits anyway.
var streamDrain = 2 * time.Second

// stream is `gh-run-tap stream` (Slice 2 spec section 4).
func stream(ctx context.Context, args []string, stdout, stderr io.Writer, log *slog.Logger) int {
	fs := flag.NewFlagSet("stream", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var kf keyFlags
	kf.register(fs)
	ttl := fs.Int("ttl-minutes", ttlDefault, "minutes until the subscription and the process end, 1 to 10080")
	onlyFinal := fs.Bool("only-final", false, "print completed states only")
	asJSON := fs.Bool("json", false, "print NDJSON instead of text")
	sockFlag := fs.String("socket", "", "daemon socket path (default ~/.gh-run-tap/tap.sock)")
	if !parse(fs, args, stderr) {
		return exitUsage
	}
	k := kf.key()
	if err := k.Validate(); err != nil {
		fmt.Fprintf(stderr, "gh-run-tap stream: %v\n", err)
		return exitUsage
	}
	if *ttl < 1 || *ttl > ttlMax {
		fmt.Fprintln(stderr, "gh-run-tap stream: --ttl-minutes must be 1 to 10080")
		return exitUsage
	}
	sock, ok := socketFlag(*sockFlag, stderr)
	if !ok {
		return exitError
	}

	o := newOut(stdout)
	p := &streamPrinter{out: o, json: *asJSON, onlyFinal: *onlyFinal, now: clockNow, hold: true, expired: make(chan struct{})}
	sess := newSession(sock, p, log)
	runCtx, stop := context.WithCancel(context.Background())
	if err := sess.Connect(ctx); err != nil {
		stop()
		return connectCode("stream", err, stderr)
	}
	ran := make(chan struct{})
	go func() {
		sess.Run(runCtx)
		close(ran)
	}()
	defer func() {
		// Closing the socket ends the subscription.
		stop()
		select {
		case <-ran:
		case <-time.After(streamDrain):
			log.Warn("session did not stop; exiting anyway")
		}
	}()

	sub, err := sess.Subscribe(ctx, k, tapclient.SubOptions{TTLMinutes: *ttl})
	if err != nil {
		if ctx.Err() != nil {
			return exitSIGINT
		}
		return subscribeCode("stream", err, stderr)
	}
	log.Info("subscribed", "sub_id", sub.ID, "key", k.Describe(), "replays", len(sub.Replays))
	expiry := time.NewTimer(time.Duration(*ttl) * streamMinute)
	defer expiry.Stop()
	p.release(sub.Replays)

	select {
	case code := <-o.done:
		return code
	case <-p.expired:
		if err := o.failed(); err != nil {
			return writeCode(err)
		}
		return exitOK
	case <-expiry.C:
		if !sess.Connected() {
			log.Warn("subscription expired while the daemon was unreachable")
			return exitUnreachable
		}
		p.Expired(sub.ID)
		if err := o.failed(); err != nil {
			return writeCode(err)
		}
		return exitOK
	case <-ctx.Done():
		return exitSIGINT
	}
}

// streamPrinter is stream's Handler. Until release, it queues what the
// session delivers, so the replays from subscribe print first.
type streamPrinter struct {
	out       *out
	json      bool
	onlyFinal bool
	now       func() time.Time

	mu      sync.Mutex
	hold    bool
	queue   [][]byte
	ended   bool
	expired chan struct{}
}

// release prints replays, oldest first, then whatever was queued.
func (p *streamPrinter) release(replays []*event.Event) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ended {
		return
	}
	for _, e := range replays {
		if b := p.run(e, true); b != nil {
			p.out.line(b)
		}
	}
	for _, b := range p.queue {
		p.out.line(b)
	}
	p.queue = nil
	p.hold = false
}

func (p *streamPrinter) emit(b []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ended {
		return
	}
	if p.hold {
		p.queue = append(p.queue, b)
		return
	}
	p.out.line(b)
}

// run formats one state, or returns nil when --only-final drops it.
func (p *streamPrinter) run(e *event.Event, replay bool) []byte {
	if p.onlyFinal && e.Action != "completed" {
		return nil
	}
	if !p.json {
		return []byte(tapclient.TextRun(e.Line))
	}
	return mustJSON(tapclient.JSONRun{Type: tapclient.KindRun, RunState: tapclient.State(e, p.now(), replay)})
}

func (p *streamPrinter) Run(e *event.Event, _ []string, replay bool) {
	if b := p.run(e, replay); b != nil {
		p.emit(b)
	}
}

func (p *streamPrinter) Gap(dropped int) {
	switch {
	case !p.json && dropped == 0:
		p.emit([]byte(tapclient.TextGapReconnect))
	case !p.json:
		p.emit([]byte(tapclient.TextGapDropped(dropped)))
	case dropped == 0:
		p.emit(mustJSON(tapclient.JSONGap{Type: tapclient.KindGap, Reason: "reconnect"}))
	default:
		p.emit(mustJSON(tapclient.JSONGap{Type: tapclient.KindGap, Reason: "overflow", Dropped: dropped}))
	}
}

func (p *streamPrinter) Down() {
	if p.json {
		p.emit(mustJSON(tapclient.JSONNotice{Type: tapclient.KindDown}))
		return
	}
	p.emit([]byte(tapclient.TextDown))
}

// Expired prints the expired line once and ends the output.
func (p *streamPrinter) Expired(string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ended {
		return
	}
	// An expiry before release still follows the queued lines.
	for _, b := range p.queue {
		p.out.line(b)
	}
	p.queue = nil
	if p.json {
		p.out.line(mustJSON(tapclient.JSONNotice{Type: tapclient.KindExpired}))
	} else {
		p.out.line([]byte(tapclient.TextExpired))
	}
	p.ended = true
	close(p.expired)
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err) // fixed types only
	}
	return b
}
