// Package receiver is the daemon's only HTTP surface: POST /webhook on
// loopback. It runs the checks of spec section 4.2 in order and hands
// verified workflow_run payloads to the hub.
package receiver

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/event"
	"github.com/bmcreations/gh-run-tap/internal/hub"
)

// Caps and timeouts from spec section 9.
const (
	MaxBody       = 1 << 20
	MaxHeader     = 64 << 10
	MaxConcurrent = 8
	ReadTimeout   = 10 * time.Second
	WriteTimeout  = 5 * time.Second
	IdleTimeout   = 60 * time.Second
)

// Verify reports whether sig is "sha256=" followed by the hex HMAC-SHA256
// of body under secret. The compare is constant-time.
func Verify(secret, body []byte, sig string) bool {
	hexSig, ok := strings.CutPrefix(sig, "sha256=")
	if !ok {
		return false
	}
	got, err := hex.DecodeString(hexSig)
	if err != nil {
		return false
	}
	m := hmac.New(sha256.New, secret)
	m.Write(body)
	return hmac.Equal(m.Sum(nil), got)
}

// Handler serves POST /webhook.
type Handler struct {
	secret []byte
	hosts  map[string]bool
	hub    *hub.Hub
	log    *slog.Logger
}

// NewHandler returns a handler that accepts only the Host values in
// allowHosts, compared case-insensitively.
func NewHandler(secret string, allowHosts []string, h *hub.Hub, log *slog.Logger) *Handler {
	hosts := map[string]bool{}
	for _, a := range allowHosts {
		hosts[strings.ToLower(a)] = true
	}
	return &Handler{secret: []byte(secret), hosts: hosts, hub: h, log: log}
}

func (h *Handler) reject(w http.ResponseWriter, code int, counter, guid string) {
	h.hub.Count(counter)
	h.log.Info("delivery", "guid", guid, "verdict", "rejected", "reason", counter, "status", code)
	respond(w, code)
}

// respond starts the write timeout when the response is decided, not when
// the headers were read, so a slow body does not eat into it.
func respond(w http.ResponseWriter, code int) {
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(WriteTimeout))
	w.WriteHeader(code)
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	guid := r.Header.Get("X-GitHub-Delivery")
	if !validGUID(guid) {
		guid = "invalid"
	}
	if r.URL.Path != "/webhook" {
		h.reject(w, http.StatusNotFound, hub.CountNotFound, guid)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		h.reject(w, http.StatusMethodNotAllowed, hub.CountMethod, guid)
		return
	}
	if !h.hosts[strings.ToLower(r.Host)] {
		h.reject(w, http.StatusForbidden, hub.CountHost, guid)
		return
	}
	if _, ok := r.Header["Origin"]; ok {
		h.reject(w, http.StatusForbidden, hub.CountOrigin, guid)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, MaxBody+1))
	if err != nil {
		h.reject(w, http.StatusBadRequest, hub.CountReadError, guid)
		return
	}
	if len(body) > MaxBody {
		h.reject(w, http.StatusRequestEntityTooLarge, hub.CountTooLarge, guid)
		return
	}
	if !Verify(h.secret, body, r.Header.Get("X-Hub-Signature-256")) {
		h.reject(w, http.StatusUnauthorized, hub.CountSignature, guid)
		return
	}
	h.hub.RecordDelivery()
	if !json.Valid(body) {
		h.reject(w, http.StatusBadRequest, hub.CountBadJSON, guid)
		return
	}
	switch name := r.Header.Get("X-GitHub-Event"); name {
	case "ping":
		h.hub.RecordPing(pingHookID(body))
		h.log.Info("delivery", "guid", guid, "event", "ping", "verdict", "ping")
		respond(w, http.StatusOK)
	case "workflow_run":
		ev, err := event.Normalize(body, r.Header.Get("X-GitHub-Delivery"))
		if err != nil {
			h.hub.Count(hub.CountInvalid)
			h.log.Info("delivery", "guid", guid, "event", name, "verdict", "invalid_payload")
			respond(w, http.StatusAccepted)
			return
		}
		verdict, n := h.hub.Ingest(ev)
		h.log.Info("delivery", "guid", guid, "event", name, "action", ev.Action,
			"repo", ev.Repo, "run_id", ev.RunID, "verdict", string(verdict), "connections", n)
		respond(w, http.StatusAccepted)
	default:
		h.hub.Count(hub.CountOtherEvent)
		h.log.Info("delivery", "guid", guid, "event", "other", "verdict", "ignored")
		respond(w, http.StatusNoContent)
	}
}

// pingHookID reads hook_id from a verified ping body. The body is covered
// by the HMAC; the X-GitHub-Hook-ID header is not, so the header is never
// used. A missing or non-positive id is 0.
func pingHookID(body []byte) int64 {
	var p struct {
		HookID int64 `json:"hook_id"`
	}
	if json.Unmarshal(body, &p) != nil || p.HookID < 0 {
		return 0
	}
	return p.HookID
}

func validGUID(s string) bool {
	if s == "" || len(s) > 64 {
		return false
	}
	for _, c := range s {
		if !(c == '-' || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z') {
			return false
		}
	}
	return true
}

// NewServer returns an http.Server with the header cap and timeouts of
// spec section 9. WriteTimeout is left unset: respond sets the write
// deadline once the body is read. Keep-alives are off, so an idle tunnel
// connection never holds one of the MaxConcurrent slots.
func NewServer(h http.Handler, log *slog.Logger) *http.Server {
	s := &http.Server{
		Handler:           h,
		ReadTimeout:       ReadTimeout,
		ReadHeaderTimeout: ReadTimeout,
		IdleTimeout:       IdleTimeout,
		MaxHeaderBytes:    MaxHeader,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	s.SetKeepAlivesEnabled(false)
	return s
}

// Listen binds 127.0.0.1:port and caps it at MaxConcurrent open
// connections. Further connections wait in the kernel's accept queue.
func Listen(port int) (net.Listener, error) {
	l, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err != nil {
		return nil, err
	}
	return LimitListener(l, MaxConcurrent), nil
}

// LimitListener returns a listener that accepts at most n open
// connections at once.
func LimitListener(l net.Listener, n int) net.Listener {
	return &limitListener{Listener: l, sem: make(chan struct{}, n), done: make(chan struct{})}
}

type limitListener struct {
	net.Listener
	sem       chan struct{}
	done      chan struct{}
	closeOnce sync.Once
}

func (l *limitListener) Accept() (net.Conn, error) {
	select {
	case l.sem <- struct{}{}:
	case <-l.done:
		return nil, net.ErrClosed
	}
	c, err := l.Listener.Accept()
	if err != nil {
		<-l.sem
		return nil, err
	}
	return &limitConn{Conn: c, release: func() { <-l.sem }}, nil
}

func (l *limitListener) Close() error {
	l.closeOnce.Do(func() { close(l.done) })
	return l.Listener.Close()
}

type limitConn struct {
	net.Conn
	once    sync.Once
	release func()
}

func (c *limitConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(c.release)
	return err
}
