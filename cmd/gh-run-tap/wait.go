package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/tapclient"
)

// waitSettle overrides the settle window. Tests only; 0 keeps the default.
var waitSettle time.Duration

// waitCmd is `gh-run-tap wait` (Slice 2 spec section 5.3).
func waitCmd(ctx context.Context, args []string, stdout, stderr io.Writer, log *slog.Logger) int {
	fs := flag.NewFlagSet("wait", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var kf keyFlags
	kf.register(fs)
	until := fs.String("until", tapclient.UntilSettled, "settled, completed or change")
	timeout := fs.Duration("timeout", tapclient.WaitTimeout, "how long to wait, 1s to 1h")
	after := fs.String("after", "", "cursor from an earlier result")
	asJSON := fs.Bool("json", false, "print the result as one JSON object")
	sockFlag := fs.String("socket", "", "daemon socket path (default ~/.gh-run-tap/tap.sock)")
	if !parse(fs, args, stderr) {
		return exitUsage
	}
	if *timeout == 0 {
		// Validate reads a zero timeout as unset and applies the default.
		fmt.Fprintln(stderr, "gh-run-tap wait: --timeout must be 1s to 1h")
		return exitUsage
	}
	req, err := tapclient.WaitRequest{Key: kf.key(), Until: *until, Timeout: *timeout, After: *after, Settle: waitSettle}.Validate()
	if err != nil {
		fmt.Fprintf(stderr, "gh-run-tap wait: %v\n", err)
		return exitUsage
	}
	sock, ok := socketFlag(*sockFlag, stderr)
	if !ok {
		return exitError
	}

	sess := newSession(sock, nil, log)
	if err := sess.Connect(ctx); err != nil {
		if ctx.Err() != nil {
			return exitSIGINT
		}
		return connectCode("wait", err, stderr)
	}
	// The session outlives ctx, so Wait can unsubscribe after a signal.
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

	res, err := tapclient.Wait(ctx, sess, req)
	if err != nil {
		var code int
		switch {
		case errors.Is(err, tapclient.ErrBadKey), errors.Is(err, tapclient.ErrBadWait), errors.Is(err, tapclient.ErrBadCursor):
			fmt.Fprintf(stderr, "gh-run-tap wait: %v\n", err)
			code = exitUsage
		default:
			code = subscribeCode("wait", err, stderr)
		}
		return code
	}
	log.Info("wait returned", "outcome", res.Outcome, "runs", len(res.Runs), "red", res.Red, "waited_seconds", res.WaitedSeconds)

	o := newOut(stdout)
	if *asJSON {
		o.line(mustJSON(res))
	} else {
		for _, s := range res.Changed {
			if !o.line([]byte(tapclient.TextRun(s.Line))) {
				break
			}
		}
		o.line([]byte(waitSummary(res)))
	}
	if err := o.failed(); err != nil {
		return writeCode(err)
	}

	switch res.Outcome {
	case tapclient.OutcomeMatched:
		if res.Red > 0 {
			return exitRed
		}
		return exitOK
	case tapclient.OutcomeTimeout:
		if res.Daemon == "unreachable" {
			return exitUnreachable
		}
		return exitTimeout
	default:
		return exitSIGINT
	}
}

// waitSummary is the text result's last line. Every part is a constant, an
// integer, a boolean or the cursor, which is base64url.
func waitSummary(r tapclient.WaitResult) string {
	var b strings.Builder
	b.WriteString("wait ")
	b.WriteString(r.Outcome)
	if r.Reason != "" {
		b.WriteString(" reason=" + r.Reason)
	}
	b.WriteString(" runs=" + strconv.Itoa(len(r.Runs)+r.RunsOmitted))
	b.WriteString(" pending=" + strconv.Itoa(r.Pending))
	b.WriteString(" red=" + strconv.Itoa(r.Red))
	b.WriteString(" replay=" + strconv.FormatBool(r.Replay))
	b.WriteString(" gap=" + strconv.FormatBool(r.Gap))
	b.WriteString(" cursor=" + r.Cursor)
	return b.String()
}
