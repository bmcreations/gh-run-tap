package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/sysexec"
	"github.com/bmcreations/gh-run-tap/internal/t3adapter"
)

// threadEnv names the default T3 thread when --thread is absent.
const threadEnv = "GH_RUN_TAP_T3_THREAD"

// lookT3 finds the t3 executable. Tests replace it so they never run the
// real one.
var lookT3 = func() (string, error) { return sysexec.LookPath("t3") }

// t3Env is the environment the t3 child starts from. The adapter removes
// GH_RUN_TAP_SECRET from it.
var t3Env = os.Environ

// t3Tune, when set, adjusts the adapter config. Tests use it to shorten
// the pacing timers.
var t3Tune func(*t3adapter.Config)

// t3Cmd is `gh-run-tap t3` (Slice 2 spec section 6).
func t3Cmd(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer, log *slog.Logger) int {
	fs := flag.NewFlagSet("t3", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var kf keyFlags
	kf.register(fs)
	thread := fs.String("thread", "", "T3 thread id (default $"+threadEnv+")")
	ttl := fs.Int("ttl-minutes", ttlDefault, "minutes until the subscription and the process end, 1 to 10080")
	allStates := fs.Bool("all-states", false, "forward every state, not only completed")
	maxMessages := fs.Int("max-messages", t3adapter.MaxMessages, "messages to send before stopping, 1 to 200")
	baseDir := fs.String("base-dir", "", "passed to t3 as --base-dir")
	dryRun := fs.Bool("dry-run", false, "print each message to stdout instead of running t3")
	sockFlag := fs.String("socket", "", "daemon socket path (default ~/.gh-run-tap/tap.sock)")
	if !parse(fs, args, stderr) {
		return exitUsage
	}
	id := *thread
	if id == "" {
		id = getenv(threadEnv)
	}
	sock, ok := socketFlag(*sockFlag, stderr)
	if !ok {
		return exitError
	}
	cfg := t3adapter.Config{
		Thread: id, Key: kf.key(), BaseDir: *baseDir, AllStates: *allStates,
		MaxMessages: *maxMessages, TTLMinutes: *ttl, TTL: time.Duration(*ttl) * streamMinute,
		DryRun: *dryRun, Stdout: stdout, SocketPath: sock, Logger: log,
		SessionNow: clockNow, SessionBackoff: backoffBase,
	}
	if *maxMessages < 1 {
		// Validate treats zero as the default; a flag value of 0 is an error.
		fmt.Fprintln(stderr, "gh-run-tap t3: --max-messages must be 1 to 200")
		return exitUsage
	}
	if !*dryRun {
		cfg.T3 = "t3" // placeholder so Validate checks the rest first
	}
	if _, err := cfg.Validate(); err != nil {
		fmt.Fprintf(stderr, "gh-run-tap t3: %v\n", err)
		return exitUsage
	}
	if !*dryRun {
		path, err := lookT3()
		if err != nil {
			fmt.Fprintln(stderr, "gh-run-tap t3: t3 not found on PATH; install T3 Code's t3 command or use --dry-run")
			return exitStopped
		}
		cfg.T3 = path
		cfg.Env = t3Env()
	}
	if t3Tune != nil {
		t3Tune(&cfg)
	}
	return t3adapter.Run(ctx, cfg)
}
