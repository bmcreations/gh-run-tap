package tapsock_test

import (
	"bufio"
	"context"
	"errors"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/tapsock"
	"github.com/bmcreations/gh-run-tap/internal/testkit"
)

// fakeDaemon accepts one connection, sends hello, and answers each request
// line with the next script entry: the lines written in reply to it.
func fakeDaemon(t *testing.T, script ...[]string) string {
	t.Helper()
	path := filepath.Join(testkit.SocketDir(t), "tap.sock")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		nc, err := ln.Accept()
		if err != nil {
			return
		}
		defer nc.Close()
		nc.Write([]byte(`{"type":"hello","v":1}` + "\n"))
		sc := bufio.NewScanner(nc)
		for _, lines := range script {
			if !sc.Scan() {
				return
			}
			for _, l := range lines {
				if _, err := nc.Write([]byte(l + "\n")); err != nil {
					return
				}
			}
		}
		for sc.Scan() {
		}
	}()
	return path
}

func dialFake(t *testing.T, ctx context.Context, script ...[]string) *tapsock.Client {
	t.Helper()
	cl, err := tapsock.Dial(ctx, fakeDaemon(t, script...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cl.Close() })
	return cl
}

// B18: a line of a type the client does not know, arriving while a request
// waits, is dropped. The request resolves on the real reply after it.
func TestClientDropsUnknownLineType(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cl := dialFake(t, ctx, []string{
		`{"type":"notice","sub_id":"s1","message":"from a newer daemon"}`,
		`{"type":"hello","v":2}`,
		`null`,
		`{}`,
		`{"type":"ok","removed":true}`,
	})
	r, err := cl.Do(ctx, tapsock.Request{Op: "unsubscribe", SubID: "s1"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if r.Type != tapsock.TypeOK || r.Removed == nil || !*r.Removed {
		t.Fatalf("reply = %+v, want the ok after the unknown lines", r)
	}
	select {
	case m := <-cl.Messages():
		t.Fatalf("unknown line reached Messages: %+v", m)
	default:
	}
}

// B18: an event line with fields this client does not know still decodes.
func TestClientEventWithUnknownFields(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cl := dialFake(t, ctx, []string{
		`{"type":"ok","sub_id":"s1","replayed":0}`,
		`{"type":"event","repo":"a/b","action":"completed","conclusion":"success","sub_ids":["s1"],"stuck_s":1920,"future":{"x":1}}`,
	})
	if _, err := cl.Do(ctx, tapsock.Request{Op: "subscribe", Repo: "a/b", SHA: "9f2c1ab"}, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-cl.Messages():
		if m.Type != tapsock.TypeEvent || m.Event == nil || m.Event.Repo != "a/b" || m.Event.Action != "completed" || m.Event.Conclusion == nil || *m.Event.Conclusion != "success" || len(m.Event.SubIDs) != 1 {
			t.Fatalf("message = %+v event %+v", m, m.Event)
		}
	case <-ctx.Done():
		t.Fatal("event with unknown fields was not delivered")
	}
}

// Every reply type the server writes (ok, error, list, status) still
// resolves a pending request. Dropping one would hang the client.
func TestClientEveryReplyTypeResolves(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cl := dialFake(t, ctx,
		[]string{`{"type":"ok","sub_id":"s1","replayed":1}`, `{"type":"event","repo":"a/b","action":"requested","replay":true}`},
		[]string{`{"type":"ok","removed":false}`},
		[]string{`{"type":"error","code":"bad_request","message":"no"}`},
		[]string{`{"type":"list","subscriptions":[],"status":{}}`},
		[]string{`{"type":"status","status":{}}`},
	)
	r, err := cl.Do(ctx, tapsock.Request{Op: "subscribe"}, nil)
	if err != nil || r.Type != tapsock.TypeOK || r.SubID != "s1" || len(r.Replays) != 1 || !r.Replays[0].Replay {
		t.Fatalf("subscribe: %+v, %v", r, err)
	}
	r, err = cl.Do(ctx, tapsock.Request{Op: "unsubscribe"}, nil)
	if err != nil || r.Type != tapsock.TypeOK || r.Removed == nil || *r.Removed {
		t.Fatalf("unsubscribe: %+v, %v", r, err)
	}
	_, err = cl.Do(ctx, tapsock.Request{Op: "x"}, nil)
	var re *tapsock.ReplyError
	if !errors.As(err, &re) || re.Code != "bad_request" {
		t.Fatalf("error reply: %v", err)
	}
	r, err = cl.Do(ctx, tapsock.Request{Op: "list"}, nil)
	if err != nil || r.Type != tapsock.TypeList || r.Status == nil {
		t.Fatalf("list: %+v, %v", r, err)
	}
	r, err = cl.Do(ctx, tapsock.Request{Op: "status"}, nil)
	if err != nil || r.Type != tapsock.TypeStatus || r.Status == nil {
		t.Fatalf("status: %+v, %v", r, err)
	}
}
