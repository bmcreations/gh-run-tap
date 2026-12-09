package mcpchannel

import (
	"context"
	"encoding/json"
	"errors"
	"sync"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Claude Code channels push a message into a running session without a
// tool call: the server declares experimental["claude/channel"] and sends
// notifications/claude/channel. go-sdk has no call for a notification
// method it does not know, so the adapter writes the JSON-RPC message to
// the connection the SDK serves on.
const (
	channelCapability = "claude/channel"
	channelMethod     = "notifications/claude/channel"
)

var errNotConnected = errors.New("mcp: not connected")

// transport wraps the transport the server runs on and returns a
// connection that can also send channel notifications.
type transport struct {
	mcp.Transport

	mu   sync.Mutex
	conn *conn
}

func (t *transport) Connect(ctx context.Context) (mcp.Connection, error) {
	c, err := t.Transport.Connect(ctx)
	if err != nil {
		return nil, err
	}
	wc := &conn{Connection: c, subscribeCalls: map[any]bool{}}
	t.mu.Lock()
	t.conn = wc
	t.mu.Unlock()
	return wc, nil
}

func (t *transport) current() *conn {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.conn
}

// notify sends one channel message: a JSON-RPC request with no id.
func (t *transport) notify(ctx context.Context, content string, meta map[string]string) error {
	c := t.current()
	if c == nil {
		return errNotConnected
	}
	return c.notify(ctx, content, meta)
}

// queueAfterSubscribe arranges for content and meta to be sent right after
// the response to the subscribe call now being handled. sent runs once it
// has gone out.
func (t *transport) queueAfterSubscribe(content string, meta map[string]string, sent func()) {
	if c := t.current(); c != nil {
		c.mu.Lock()
		c.after = &afterMsg{content: content, meta: meta, sent: sent}
		c.mu.Unlock()
	}
}

type afterMsg struct {
	content string
	meta    map[string]string
	sent    func()
}

// conn notes the ids of incoming tools/call requests for subscribe, so the
// canary can follow the subscribe result on the wire. A tool handler cannot
// write after its own result, so the ordering is kept here.
//
// Wrapping hides the SDK's unexported sessionUpdated hook from the stdio
// connection, so it never learns the negotiated protocol version. The only
// effect in go-sdk v1.8.0 is that JSON-RPC batches are not refused for
// 2025-06-18 and later; Claude Code does not send batches.
type conn struct {
	mcp.Connection

	mu             sync.Mutex
	subscribeCalls map[any]bool
	after          *afterMsg
}

func (c *conn) Read(ctx context.Context) (jsonrpc.Message, error) {
	msg, err := c.Connection.Read(ctx)
	if req, ok := msg.(*jsonrpc.Request); ok && req.ID.IsValid() && req.Method == "tools/call" {
		var p struct {
			Name string `json:"name"`
		}
		if json.Unmarshal(req.Params, &p) == nil && p.Name == "subscribe" {
			c.mu.Lock()
			c.subscribeCalls[req.ID.Raw()] = true
			c.mu.Unlock()
		}
	}
	return msg, err
}

func (c *conn) Write(ctx context.Context, msg jsonrpc.Message) error {
	resp, ok := msg.(*jsonrpc.Response)
	if !ok {
		return c.Connection.Write(ctx, msg)
	}
	c.mu.Lock()
	isSub := c.subscribeCalls[resp.ID.Raw()]
	delete(c.subscribeCalls, resp.ID.Raw())
	c.mu.Unlock()
	if err := c.Connection.Write(ctx, msg); err != nil || !isSub {
		return err
	}
	c.mu.Lock()
	a := c.after
	c.after = nil
	c.mu.Unlock()
	if a == nil {
		return nil
	}
	err := c.notify(ctx, a.content, a.meta)
	if err == nil && a.sent != nil {
		a.sent()
	}
	return err
}

func (c *conn) notify(ctx context.Context, content string, meta map[string]string) error {
	params, err := json.Marshal(struct {
		Content string            `json:"content"`
		Meta    map[string]string `json:"meta,omitempty"`
	}{content, meta})
	if err != nil {
		return err
	}
	return c.Connection.Write(ctx, &jsonrpc.Request{Method: channelMethod, Params: params})
}
