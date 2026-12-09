package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"log/slog"
	"os"
	"runtime"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/onboard"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
)

// onboardCmd runs setup, doctor or uninstall against this machine. Tests
// call the onboard package with a fake Env instead: launchctl's gui/<uid>
// domain and the Keychain ignore HOME, so a re-exec'd test binary would
// touch the real ones.
func onboardCmd(f func(context.Context, *onboard.Env, []string) int) subcommand {
	return func(args []string, getenv func(string) string, stdout, stderr io.Writer, _ *slog.Logger) int {
		home, err := os.UserHomeDir()
		if err != nil {
			fmt.Fprintf(stderr, "gh-run-tap: %v\n", err)
			return 1
		}
		tty := false
		if fi, err := os.Stdin.Stat(); err == nil {
			tty = fi.Mode()&os.ModeCharDevice != 0
		}
		e := &onboard.Env{
			Home:       home,
			UID:        os.Getuid(),
			GOOS:       runtime.GOOS,
			TempDirs:   onboard.DefaultTempDirs(),
			Now:        time.Now,
			Sleep:      onboard.SleepCtx,
			Rand:       rand.Reader,
			Getenv:     getenv,
			Runner:     sysexec.Exec{},
			LookPath:   sysexec.LookPath,
			Executable: os.Executable,
			Probe:      onboard.DefaultProbe,
			Stdin:      os.Stdin,
			StdinTTY:   tty,
			Stdout:     stdout,
			Stderr:     stderr,
			Build:      resolveBuild(version, commit, date, readBuildInfo).String(),
			Commands:   commandNames(),
		}
		return withSignals(func(ctx context.Context) int { return f(ctx, e, args) })
	}
}
