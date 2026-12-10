package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/tapclient"
	"github.com/bmcreations/gh-run-tap/internal/tapsock"
)

// Exit codes (Slice 2 spec section 7).
const (
	exitOK          = 0
	exitError       = 1
	exitUsage       = 2
	exitUnreachable = 3
	exitTimeout     = 4
	exitStopped     = 5
	exitRed         = 6
	exitSIGINT      = 130
	exitSIGTERM     = 143
)

// Session seams. Tests set the clock to the test hub's and shorten the
// reconnect backoff.
var (
	clockNow    = time.Now
	backoffBase = tapclient.BackoffBase
)

// newSession builds the session stream, wait and t3 share.
func newSession(sock string, h tapclient.Handler, log *slog.Logger) *tapclient.Session {
	return tapclient.New(tapclient.Options{
		SocketPath: sock, Handler: h, Logger: log, Now: clockNow, BackoffBase: backoffBase,
	})
}

// keyFlags are the run-key flags stream, wait and t3 share.
type keyFlags struct {
	repo, sha, workflow string
	pr                  int64
}

func (k *keyFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&k.repo, "repo", "", "repository as owner/name (required)")
	fs.StringVar(&k.sha, "sha", "", "head commit, 7 to 64 hex characters")
	fs.Int64Var(&k.pr, "pr", 0, "pull request number")
	fs.StringVar(&k.workflow, "workflow", "", "workflow name")
}

func (k *keyFlags) key() tapclient.Key {
	return tapclient.Key{Repo: k.repo, SHA: k.sha, PR: k.pr, Workflow: k.workflow}
}

// parse parses args and refuses stray positional arguments.
func parse(fs *flag.FlagSet, args []string, stderr io.Writer) bool {
	if err := fs.Parse(args); err != nil {
		return false
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "gh-run-tap %s: unexpected argument %q\n", fs.Name(), fs.Arg(0))
		return false
	}
	return true
}

// socketFlag resolves --socket, defaulting to ~/.gh-run-tap/tap.sock.
func socketFlag(sock string, stderr io.Writer) (string, bool) {
	if sock != "" {
		return sock, true
	}
	return defaultSocket(stderr)
}

// connectCode reports a failed first dial: 3 when the daemon cannot be
// reached, 1 when it refused the connection.
func connectCode(cmd string, err error, stderr io.Writer) int {
	if errors.Is(err, tapclient.ErrUnreachable) {
		fmt.Fprintf(stderr, "gh-run-tap %s: %v; run gh-run-tap setup, or start it with gh-run-tap serve\n", cmd, tapclient.ErrUnreachable)
		return exitUnreachable
	}
	fmt.Fprintf(stderr, "gh-run-tap %s: %s\n", cmd, tapclient.ErrText(err))
	return exitError
}

// subscribeCode reports a failed subscribe.
func subscribeCode(cmd string, err error, stderr io.Writer) int {
	if unreachable(err) {
		return connectCode(cmd, tapclient.ErrUnreachable, stderr)
	}
	if errors.Is(err, tapclient.ErrUnexpectedReply) {
		fmt.Fprintf(stderr, "gh-run-tap %s: subscribe failed: the daemon sent an unexpected reply\n", cmd)
		return exitError
	}
	fmt.Fprintf(stderr, "gh-run-tap %s: subscribe refused: %s\n", cmd, tapclient.ErrText(err))
	return exitError
}

func unreachable(err error) bool {
	return errors.Is(err, tapclient.ErrUnreachable) || errors.Is(err, tapclient.ErrClosed) ||
		errors.Is(err, tapsock.ErrClosed)
}

// withSignals runs f with a context that SIGINT and SIGTERM cancel, and
// returns 130 or 143 when a signal arrived, whatever f returned. A
// cancelled f returns exitSIGINT itself, so in-process tests that cancel
// the context see 130. SIGPIPE is ignored, so a stdout write to a closed
// pipe returns EPIPE instead of killing the process.
func withSignals(f func(ctx context.Context) int) int {
	signal.Ignore(syscall.SIGPIPE)
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigs)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var mu sync.Mutex
	sigCode := 0
	go func() {
		select {
		case s := <-sigs:
			mu.Lock()
			sigCode = exitSIGINT
			if s == syscall.SIGTERM {
				sigCode = exitSIGTERM
			}
			mu.Unlock()
			cancel()
		case <-ctx.Done():
		}
	}()
	code := f(ctx)
	mu.Lock()
	defer mu.Unlock()
	if sigCode != 0 {
		return sigCode
	}
	return code
}

// out writes stdout lines. The first failed write stops it: EPIPE means
// the reader left, which is exit 0; any other error is exit 1.
type out struct {
	mu   sync.Mutex
	w    io.Writer
	err  error
	done chan int // receives the exit code of the first failed write
}

func newOut(w io.Writer) *out { return &out{w: w, done: make(chan int, 1)} }

// line writes b plus a newline. It reports false once writing has failed.
func (o *out) line(b []byte) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.err != nil {
		return false
	}
	buf := make([]byte, 0, len(b)+1)
	buf = append(append(buf, b...), '\n')
	if _, err := o.w.Write(buf); err != nil {
		o.err = err
		code := exitError
		if errors.Is(err, syscall.EPIPE) {
			code = exitOK
		}
		o.done <- code
		return false
	}
	return true
}

// failed returns the write error, if any.
func (o *out) failed() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.err
}

// writeCode is the exit code for a failed write: 0 for EPIPE.
func writeCode(err error) int {
	if errors.Is(err, syscall.EPIPE) {
		return exitOK
	}
	return exitError
}
