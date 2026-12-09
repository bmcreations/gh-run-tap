// Command gh-run-tap receives GitHub workflow_run webhooks on loopback and
// hands run state to agent sessions over a local socket.
//
//	gh-run-tap serve   the shared daemon: webhook receiver plus socket
//	gh-run-tap mcp     the stdio MCP channel server for one Claude Code session
//	gh-run-tap version the build's version, commit and date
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
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/bmcreations/gh-run-tap/internal/daemon"
	"github.com/bmcreations/gh-run-tap/internal/mcpchannel"
	"github.com/bmcreations/gh-run-tap/internal/secret"
	"github.com/bmcreations/gh-run-tap/internal/tapsock"
)

// keychain is the Keychain lookup. Tests replace it so they never read the
// real Keychain.
var keychain secret.Lookup = secret.Keychain

func main() {
	os.Exit(run(os.Args[1:], os.Getenv, os.Stdout, os.Stderr))
}

const usage = `usage:
  gh-run-tap serve [--port 18470] [--allow-host host:port]... [--socket path]
  gh-run-tap mcp [--socket path]
  gh-run-tap version
`

type hostList []string

func (h *hostList) String() string     { return fmt.Sprint(*h) }
func (h *hostList) Set(v string) error { *h = append(*h, v); return nil }

func run(args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	log := slog.New(slog.NewTextHandler(stderr, nil))
	switch args[0] {
	case "serve":
		return serve(args[1:], getenv, log, stderr)
	case "mcp":
		return runMCP(args[1:], log, stderr)
	case "version":
		return printVersion(args[1:], stdout, stderr)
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

	s, err := secret.Load(getenv, keychain)
	if err != nil {
		// err never contains the secret.
		fmt.Fprintf(stderr, "gh-run-tap: %v\n", err)
		return 1
	}
	d, err := daemon.Start(daemon.Config{
		Secret: s, Port: *port, AllowHosts: hosts, SocketPath: *sock, Logger: log,
	})
	if err != nil {
		fmt.Fprintf(stderr, "gh-run-tap: %v\n", err)
		return 1
	}

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigs)
	code := 0
	select {
	case sig := <-sigs:
		log.Info("shutting down", "signal", sig.String())
	case err := <-d.Errors():
		log.Error("listener stopped", "err", err.Error())
		code = 1
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := d.Close(ctx); err != nil {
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
