package tapsock

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
)

// maxDaemonLine bounds one line from the daemon. A list reply with many
// cached runs is the largest.
const maxDaemonLine = 64 << 20

// ErrClosed is returned once the connection to the daemon is gone.
var ErrClosed = errors.New("tapsock: connection closed")

// Client is one connection to the daemon. Requests go one at a time, since
// the protocol has no request ids: replies come back in order. Unsolicited
// lines arrive on Messages.
type Client struct {
	nc net.Conn

	reqMu sync.Mutex // one request in flight

	mu      sync.Mutex
	pending *pending
	err     error

	msgs chan Message
	done chan struct{}
}

type pending struct {
	ch   chan Reply
	hook func(*Reply)
}

// Dial connects to the daemon at path and reads its hello line.
func Dial(ctx context.Context, path string) (*Client, error) {
	var d net.Dialer
	nc, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		return nil, err
	}
	sc := bufio.NewScanner(nc)
	sc.Buffer(make([]byte, 0, 64<<10), maxDaemonLine)
	nc.SetReadDeadline(time.Now().Add(5 * time.Second))
	var hello Reply
	if !sc.Scan() || json.Unmarshal(sc.Bytes(), &hello) != nil || hello.Type != TypeHello {
		nc.Close()
		if hello.Type == TypeError {
			return nil, fmt.Errorf("daemon refused the connection: %w", &ReplyError{Code: hello.Code, Message: hello.Message})
		}
		return nil, errors.New("daemon sent no hello")
	}
	nc.SetReadDeadline(time.Time{})
	c := &Client{nc: nc, msgs: make(chan Message, QueueCap), done: make(chan struct{})}
	go c.readLoop(sc)
	return c, nil
}

// Messages delivers event, gap and expired lines. It is closed when the
// connection ends.
func (c *Client) Messages() <-chan Message { return c.msgs }

// Done is closed when the connection ends.
func (c *Client) Done() <-chan struct{} { return c.done }

// Close ends the connection.
func (c *Client) Close() error { return c.nc.Close() }

func (c *Client) readLoop(sc *bufio.Scanner) {
	defer func() {
		c.mu.Lock()
		if c.err == nil {
			c.err = ErrClosed
		}
		p := c.pending
		c.pending = nil
		c.mu.Unlock()
		if p != nil {
			close(p.ch)
		}
		close(c.msgs)
		close(c.done)
		c.nc.Close()
	}()
	for sc.Scan() {
		var head struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(sc.Bytes(), &head) != nil {
			continue
		}
		switch head.Type {
		case TypeEvent:
			var ev event.Event
			if json.Unmarshal(sc.Bytes(), &ev) == nil {
				c.msgs <- Message{Type: TypeEvent, Event: &ev}
			}
		case TypeGap, TypeExpired:
			var m Message
			if json.Unmarshal(sc.Bytes(), &m) == nil {
				c.msgs <- m
			}
		case TypeOK, TypeError, TypeList, TypeStatus:
			var r Reply
			if json.Unmarshal(sc.Bytes(), &r) != nil {
				continue
			}
			// The daemon writes an ok and its replay events together.
			if r.Type == TypeOK && r.Replayed != nil {
				for i := 0; i < *r.Replayed && sc.Scan(); i++ {
					var ev event.Event
					if json.Unmarshal(sc.Bytes(), &ev) == nil {
						r.Replays = append(r.Replays, &ev)
					}
				}
			}
			c.mu.Lock()
			p := c.pending
			c.pending = nil
			c.mu.Unlock()
			if p != nil {
				// The hook runs before the next line is read, so state it
				// records is in place before any later event arrives. An
				// error reply creates no state, so it skips the hook.
				if p.hook != nil && r.Type == TypeOK {
					p.hook(&r)
				}
				p.ch <- r
			}
		default:
			// A type this client does not know, from a newer daemon, or a
			// hello after the first: dropped, so it cannot answer the
			// pending request in place of its reply.
		}
	}
}

// Do sends req and waits for its reply. hook, when not nil, runs on the
// reader goroutine before any later line is read, and only for an ok reply. An error reply from the
// daemon is returned as a *ReplyError.
func (c *Client) Do(ctx context.Context, req Request, hook func(*Reply)) (Reply, error) {
	c.reqMu.Lock()
	defer c.reqMu.Unlock()
	p := &pending{ch: make(chan Reply, 1), hook: hook}
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return Reply{}, c.err
	}
	c.pending = p
	c.mu.Unlock()

	b, err := json.Marshal(req)
	if err != nil {
		return Reply{}, err
	}
	if _, err := c.nc.Write(append(b, '\n')); err != nil {
		c.nc.Close()
		return Reply{}, ErrClosed
	}
	select {
	case r, ok := <-p.ch:
		if !ok {
			return Reply{}, ErrClosed
		}
		if r.Type == TypeError {
			return r, &ReplyError{Code: r.Code, Message: r.Message}
		}
		return r, nil
	case <-ctx.Done():
		// The reply may still come; the connection is no longer in step.
		c.nc.Close()
		return Reply{}, ctx.Err()
	}
}

// ReplyError is an error line from the daemon.
type ReplyError struct {
	Code    string
	Message string
}

func (e *ReplyError) Error() string { return e.Code + ": " + e.Message }
