// Command gh-run-tap receives GitHub workflow_run webhooks on loopback and
// hands run state to agent sessions over a local socket.
//
//	gh-run-tap serve   the shared daemon: webhook receiver plus socket
//	gh-run-tap mcp     the stdio MCP channel server for one Claude Code session
//	gh-run-tap version the build's version, commit and date
//	gh-run-tap stream  one key's run states as text or NDJSON lines
//	gh-run-tap wait    block until one key's runs settle, complete or change
//	gh-run-tap t3      forward one key's run states to a T3 Code thread
//	gh-run-tap setup   store a webhook secret and install the background service
//	gh-run-tap doctor  check the secret, the service and the daemon
//	gh-run-tap uninstall remove what setup installed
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
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"syscall"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/bmcreations/gh-run-tap/internal/daemon"
	"github.com/bmcreations/gh-run-tap/internal/logfile"
	"github.com/bmcreations/gh-run-tap/internal/mcpchannel"
	"github.com/bmcreations/gh-run-tap/internal/onboard"
	"github.com/bmcreations/gh-run-tap/internal/secret"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
	"github.com/bmcreations/gh-run-tap/internal/tapsock"
)

// keychain is the Keychain lookup. Tests replace it so they never read the
// real Keychain.
var keychain secret.Lookup = secret.Keychain{Runner: sysexec.Exec{}, GOOS: runtime.GOOS}.Lookup

func main() {
	os.Exit(run(os.Args[1:], os.Getenv, os.Stdout, os.Stderr))
}

const usage = `usage:
  gh-run-tap serve [--port 18470] [--allow-host host:port]... [--socket path] [--log-file path]
                   [--gh path]
  gh-run-tap mcp [--socket path]
  gh-run-tap version
  gh-run-tap stream --repo owner/name (--sha hex | --pr n | --workflow name)
                    [--ttl-minutes 1440] [--only-final] [--json] [--socket path]
  gh-run-tap wait --repo owner/name (--sha hex | --pr n | --workflow name)
                  [--until settled|completed|change] [--timeout 55s] [--after cursor]
                  [--json] [--socket path]
  gh-run-tap t3 --thread id --repo owner/name (--sha hex | --pr n | --workflow name)
                [--ttl-minutes 1440] [--all-states] [--max-messages 20]
                [--base-dir dir] [--dry-run] [--socket path]
  gh-run-tap setup [--dry-run] [--non-interactive] [--secret-store keychain|file]
                   [--no-service] [--no-reconcile] [--port 18470] [--socket path]
                   [--skill] [--skill-dir dir]...
  gh-run-tap doctor [--json] [--socket path]
  gh-run-tap uninstall [--dry-run] [--non-interactive] [--secret] [--skill]
`

type hostList []string

func (h *hostList) String() string     { return fmt.Sprint(*h) }
func (h *hostList) Set(v string) error { *h = append(*h, v); return nil }

// subcommand runs one subcommand with the arguments after its name.
type subcommand func(args []string, getenv func(string) string, stdout, stderr io.Writer, log *slog.Logger) int

// commands is the command table. doctor's D2 reads its names, so a build
// without stream, wait or t3 reports them as absent.
var commands map[string]subcommand

func init() {
	commands = map[string]subcommand{
		"serve": func(args []string, getenv func(string) string, _, stderr io.Writer, log *slog.Logger) int {
			return serve(args, getenv, log, stderr)
		},
		"mcp": func(args []string, _ func(string) string, _, stderr io.Writer, log *slog.Logger) int {
			return runMCP(args, log, stderr)
		},
		"version": func(args []string, _ func(string) string, stdout, stderr io.Writer, _ *slog.Logger) int {
			return printVersion(args, stdout, stderr)
		},
		"stream": func(args []string, _ func(string) string, stdout, stderr io.Writer, log *slog.Logger) int {
			return withSignals(func(ctx context.Context) int { return stream(ctx, args, stdout, stderr, log) })
		},
		"wait": func(args []string, _ func(string) string, stdout, stderr io.Writer, log *slog.Logger) int {
			return withSignals(func(ctx context.Context) int { return waitCmd(ctx, args, stdout, stderr, log) })
		},
		"t3": func(args []string, getenv func(string) string, stdout, stderr io.Writer, log *slog.Logger) int {
			return withSignals(func(ctx context.Context) int { return t3Cmd(ctx, args, getenv, stdout, stderr, log) })
		},
		"setup":     onboardCmd(onboard.Setup),
		"doctor":    onboardCmd(onboard.Doctor),
		"uninstall": onboardCmd(onboard.Uninstall),
	}
}

func commandNames() []string {
	names := make([]string, 0, len(commands))
	for n := range commands {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

func run(args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	log := slog.New(slog.NewTextHandler(stderr, nil))
	if c, ok := commands[args[0]]; ok {
		return c(args[1:], getenv, stdout, stderr, log)
	}
	switch args[0] {
	case "-h", "--help", "help":
		fmt.Fprint(stdout, usage)
		return 0
	default:
		fmt.Fprintf(stderr, "gh-run-tap: unknown command %q\n%s", args[0], usage)
		return 2
	}
}

func defaultSocket(stderr io.Writer) (string, bool) {
	p, err := tapsock.DefaultPath()
	if err != nil {
		fmt.Fprintf(stderr, "gh-run-tap: %v\n", err)
		return "", false
	}
	return p, true
}

func serve(args []string, getenv func(string) string, log *slog.Logger, stderr io.Writer) int {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	port := fs.Int("port", daemon.DefaultPort, "loopback port for the webhook receiver")
	var hosts hostList
	fs.Var(&hosts, "allow-host", "extra Host header value to accept, such as the tunnel hostname (repeatable)")
	sock := fs.String("socket", "", "socket path (default ~/.gh-run-tap/tap.sock)")
	logFile := fs.String("log-file", "", "write the log to this file, mode 0600, rotated at 5 MiB with one previous file kept (default stderr)")
	gh := fs.String("gh", "", "absolute path to gh; poll GitHub through it while agents are subscribed (default off)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	// A relative path would resolve against whatever directory launchd
	// or systemd starts in. A missing gh is not a usage error: the daemon
	// starts in state no_gh, so removing gh cannot cause a restart loop.
	if *gh != "" && !filepath.IsAbs(*gh) {
		fmt.Fprintf(stderr, "gh-run-tap: --gh must be an absolute path, got %q\n", *gh)
		return 2
	}

	// fail reports an error that stops serve. Under a service manager
	// nobody reads stderr, so it goes to the log file too. err never
	// contains the secret.
	fail := func(err error) int {
		fmt.Fprintf(stderr, "gh-run-tap: %v\n", err)
		if *logFile != "" {
			log.Error("serve cannot start", "err", err.Error())
		}
		return 1
	}
	if *logFile != "" {
		w, err := logfile.Open(*logFile, logfile.MaxBytes)
		if err != nil {
			fmt.Fprintf(stderr, "gh-run-tap: %v\n", err)
			return 1
		}
		defer w.Close()
		log = slog.New(slog.NewTextHandler(w, nil))
		if crash, err := logfile.OpenCrash(logfile.CrashPath(*logFile)); err != nil {
			log.Warn("no crash log", "err", err.Error())
		} else if err := debug.SetCrashOutput(crash, debug.CrashOptions{}); err != nil {
			crash.Close()
			log.Warn("no crash log", "err", err.Error())
		} else {
			crash.Close() // SetCrashOutput holds its own duplicate.
		}
	}
	if *sock == "" {
		p, err := tapsock.DefaultPath()
		if err != nil {
			return fail(err)
		}
		*sock = p
	}

	// The file is the last source, so HOME matters only when the
	// environment and the Keychain hold no secret. Without HOME there is no
	// file to read.
	fileLookup := func() (string, error) {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", secret.ErrNotFound
		}
		return secret.File{Path: secret.DefaultFile(home), UID: os.Getuid()}.Lookup()
	}
	s, err := secret.Load(getenv, keychain, fileLookup)
	if err != nil {
		return fail(err)
	}
	// Catch signals before the socket exists, so a SIGTERM sent as soon as
	// it appears shuts down cleanly instead of killing the process.
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigs)
	d, err := daemon.Start(daemon.Config{
		Secret: s, Port: *port, AllowHosts: hosts, SocketPath: *sock, Logger: log,
		StatePath: filepath.Join(filepath.Dir(*sock), daemon.StateFile), GH: *gh,
	})
	if err != nil {
		return fail(err)
	}

	code := 0
	select {
	case sig := <-sigs:
		log.Info("shutting down", "signal", sig.String())
	case err := <-d.Errors():
		log.Error("listener stopped", "err", err.Error())
		code = 1
	}
	if err := d.Close(); err != nil {
		log.Warn("shutdown", "err", err.Error())
	}
	return code
}

func runMCP(args []string, log *slog.Logger, stderr io.Writer) int {
	fs := flag.NewFlagSet("mcp", flag.ContinueOnError)
	fs.SetOutput(stderr)
	sock := fs.String("socket", "", "daemon socket path (default ~/.gh-run-tap/tap.sock)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *sock == "" {
		p, ok := defaultSocket(stderr)
		if !ok {
			return 1
		}
		*sock = p
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	// stdout carries JSON-RPC only; logs go to stderr.
	a := mcpchannel.New(mcpchannel.Options{SocketPath: *sock, Version: version, Logger: log})
	if err := a.Run(ctx, &mcp.StdioTransport{}); err != nil && !errors.Is(err, context.Canceled) {
		log.Error("mcp server stopped", "err", err.Error())
		return 1
	}
	return 0
}
