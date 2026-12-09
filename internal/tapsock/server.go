package tapsock

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/hub"
)

// DefaultPath returns ~/.gh-run-tap/tap.sock.
func DefaultPath() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".gh-run-tap", "tap.sock"), nil
}

// Server accepts socket connections and serves each against the hub.
type Server struct {
	hub  *hub.Hub
	log  *slog.Logger
	path string
	ln   net.Listener

	mu     sync.Mutex
	conns  map[*conn]struct{}
	closed bool
	wg     sync.WaitGroup
}

// Listen creates the socket's directory with mode 0700, refuses to start
// when another daemon answers on path, replaces a stale socket file and
// listens with mode 0600.
func Listen(path string, h *hub.Hub, log *slog.Logger) (*Server, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return nil, err
	}
	if c, err := net.DialTimeout("unix", path, time.Second); err == nil {
		c.Close()
		return nil, fmt.Errorf("a daemon is already listening on %s", path)
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		ln.Close()
		return nil, err
	}
	return &Server{hub: h, log: log, path: path, ln: ln, conns: map[*conn]struct{}{}}, nil
}

// Path returns the socket path.
func (s *Server) Path() string { return s.path }

// Serve accepts connections until Close.
func (s *Server) Serve() error {
	for {
		nc, err := s.ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed {
				return nil
			}
			return err
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			nc.Close()
			return nil
		}
		if len(s.conns) >= MaxConns {
			s.mu.Unlock()
			s.log.Warn("socket connection refused", "reason", "too_many_connections")
			nc.SetWriteDeadline(time.Now().Add(time.Second))
			writeJSON(nc, Reply{Type: TypeError, Code: "too_many_connections",
				Message: fmt.Sprintf("the daemon accepts at most %d connections", MaxConns)})
			nc.Close()
			continue
		}
		c := &conn{srv: s, nc: nc, q: newQueue(QueueCap), done: make(chan struct{})}
		s.conns[c] = struct{}{}
		s.wg.Add(2)
		s.mu.Unlock()
		go c.writeLoop()
		go c.readLoop()
	}
}

// Close stops accepting, closes every connection, waits for their
// goroutines and removes the socket file.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	conns := make([]*conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	err := s.ln.Close()
	for _, c := range conns {
		c.close()
	}
	s.wg.Wait()
	os.Remove(s.path)
	return err
}

func writeJSON(w interface{ Write([]byte) (int, error) }, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	_, err = w.Write(append(b, '\n'))
	return err
}

// conn is one client connection and the hub Sink for it.
type conn struct {
	srv *Server
	nc  net.Conn
	q   *queue

	writeMu sync.Mutex // one line at a time on nc

	closeOnce sync.Once
	done      chan struct{}
}

func (c *conn) Deliver(ev *event.Event) { c.q.push(item{ev: ev}) }
func (c *conn) Expire(id string)        { c.q.push(item{expired: id}) }
func (c *conn) Close()                  { c.close() }

func (c *conn) close() {
	c.closeOnce.Do(func() {
		close(c.done)
		c.q.close()
		c.nc.Close()
	})
}

func (c *conn) write(v any) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return writeJSON(c.nc, v)
}

func (c *conn) writeLoop() {
	defer c.srv.wg.Done()
	for {
		select {
		case <-c.done:
			return
		case <-c.q.ready:
		}
		items, dropped := c.q.take()
		c.writeMu.Lock()
		var err error
		if dropped > 0 {
			err = writeJSON(c.nc, Message{Type: TypeGap, Dropped: dropped})
		}
		for _, it := range items {
			if err != nil {
				break
			}
			if it.ev != nil {
				err = writeJSON(c.nc, EventLine{Type: TypeEvent, Event: it.ev})
			} else {
				err = writeJSON(c.nc, Message{Type: TypeExpired, SubID: it.expired})
			}
		}
		c.writeMu.Unlock()
		if err != nil {
			c.close()
			return
		}
	}
}

func (c *conn) readLoop() {
	defer c.srv.wg.Done()
	defer func() {
		c.srv.hub.Drop(c)
		c.close()
		c.srv.mu.Lock()
		delete(c.srv.conns, c)
		c.srv.mu.Unlock()
	}()
	c.srv.hub.Register(c)
	if c.write(Hello{Type: TypeHello, V: 1}) != nil {
		return
	}
	r := bufio.NewReaderSize(c.nc, MaxReqLine+1)
	for {
		line, err := r.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			c.write(Reply{Type: TypeError, Code: "line_too_long",
				Message: fmt.Sprintf("a request line may be at most %d bytes", MaxReqLine)})
			return
		}
		if err != nil {
			return
		}
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		if !c.handle(line) {
			return
		}
	}
}

func errReply(code, msg string) Reply { return Reply{Type: TypeError, Code: code, Message: msg} }

// handle answers one request line. It returns false when the connection
// should close.
func (c *conn) handle(line []byte) bool {
	var req Request
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		return c.write(errReply("bad_request", "invalid JSON request")) == nil
	}
	h := c.srv.hub
	switch req.Op {
	case "subscribe":
		// Hold the write lock across registration and the replay write, so
		// the ok line and its replay events go out together, before any
		// live event for the new subscription.
		c.writeMu.Lock()
		defer c.writeMu.Unlock()
		sub, replays, err := h.Subscribe(c, hub.SubRequest{
			Repo: req.Repo, SHA: req.SHA, PR: req.PR, Workflow: req.Workflow,
			TTLMinutes: req.TTLMinutes, ExpiresAt: req.ExpiresAt,
		})
		if err != nil {
			code := hub.ErrBadRequest.Error()
			if errors.Is(err, hub.ErrTooMany) {
				code = hub.ErrTooMany.Error()
			}
			return writeJSON(c.nc, errReply(code, err.Error())) == nil
		}
		n := len(replays)
		ok := Reply{Type: TypeOK, SubID: sub.ID, ExpiresAt: &sub.ExpiresAt, Replayed: &n}
		if sub.PR != 0 {
			ok.Note = PRNote
		}
		if writeJSON(c.nc, ok) != nil {
			return false
		}
		for _, ev := range replays {
			if writeJSON(c.nc, EventLine{Type: TypeEvent, Event: ev}) != nil {
				return false
			}
		}
		return true
	case "unsubscribe":
		removed := h.Unsubscribe(c, req.SubID)
		return c.write(Reply{Type: TypeOK, Removed: &removed}) == nil
	case "list":
		st := h.Status()
		return c.write(listReply{Type: TypeList, Subscriptions: nonNil(h.List(c)), Status: &st}) == nil
	case "status":
		st := h.Status()
		return c.write(Reply{Type: TypeStatus, Status: &st}) == nil
	default:
		return c.write(errReply("unknown_op", "op must be subscribe, unsubscribe, list or status")) == nil
	}
}

type listReply struct {
	Type          string        `json:"type"`
	Subscriptions []hub.SubInfo `json:"subscriptions"`
	Status        *hub.Status   `json:"status"`
}

func nonNil(s []hub.SubInfo) []hub.SubInfo {
	if s == nil {
		return []hub.SubInfo{}
	}
	return s
}
