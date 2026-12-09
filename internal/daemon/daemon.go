// Package daemon wires the receiver, hub and socket into gh-run-tap serve.
package daemon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/receiver"
	"github.com/bmcreations/gh-run-tap/internal/secret"
	"github.com/bmcreations/gh-run-tap/internal/tapsock"
)

// DefaultPort is the loopback port the receiver listens on.
const DefaultPort = 18470

// sweepEvery is how often expired subscriptions are removed. Matching
// checks expiry itself, so this only bounds when the expired line is sent.
const sweepEvery = 10 * time.Second

// Config configures a daemon.
type Config struct {
	Secret     string
	Port       int      // 0 picks a free port (tests)
	AllowHosts []string // added to 127.0.0.1:<port> and localhost:<port>
	SocketPath string
	Logger     *slog.Logger
	Now        func() time.Time
}

// Daemon is a running receiver plus socket.
type Daemon struct {
	Hub  *hub.Hub
	addr net.Addr
	http *http.Server
	sock *tapsock.Server

	stop chan struct{}
	wg   sync.WaitGroup
	errs chan error
}

// Start validates the secret and starts both listeners.
func Start(cfg Config) (*Daemon, error) {
	if err := secret.Check(cfg.Secret); err != nil {
		return nil, err
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	ln, err := receiver.Listen(cfg.Port)
	if err != nil {
		return nil, fmt.Errorf("listen on 127.0.0.1:%d: %w", cfg.Port, err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	hosts := append([]string{
		"127.0.0.1:" + strconv.Itoa(port),
		"localhost:" + strconv.Itoa(port),
	}, cfg.AllowHosts...)

	h := hub.New(cfg.Now)
	sock, err := tapsock.Listen(cfg.SocketPath, h, log)
	if err != nil {
		ln.Close()
		return nil, fmt.Errorf("socket %s: %w", cfg.SocketPath, err)
	}
	d := &Daemon{
		Hub:  h,
		addr: ln.Addr(),
		http: receiver.NewServer(receiver.NewHandler(cfg.Secret, hosts, h, log), log),
		sock: sock,
		stop: make(chan struct{}),
		errs: make(chan error, 2),
	}
	d.wg.Add(3)
	go func() {
		defer d.wg.Done()
		if err := d.http.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			d.errs <- err
		}
	}()
	go func() {
		defer d.wg.Done()
		if err := sock.Serve(); err != nil {
			d.errs <- err
		}
	}()
	go func() {
		defer d.wg.Done()
		t := time.NewTicker(sweepEvery)
		defer t.Stop()
		for {
			select {
			case <-d.stop:
				return
			case <-t.C:
				h.Sweep()
			}
		}
	}()
	log.Info("gh-run-tap serve started", "addr", ln.Addr().String(), "socket", cfg.SocketPath, "allow_hosts", hosts)
	return d, nil
}

// Addr returns the receiver's listen address.
func (d *Daemon) Addr() net.Addr { return d.addr }

// SocketPath returns the socket the daemon listens on.
func (d *Daemon) SocketPath() string { return d.sock.Path() }

// Errors reports a listener that stopped on its own.
func (d *Daemon) Errors() <-chan error { return d.errs }

// Close shuts both listeners down and waits for every goroutine.
func (d *Daemon) Close(ctx context.Context) error {
	close(d.stop)
	err := d.http.Shutdown(ctx)
	d.Hub.Close()
	if serr := d.sock.Close(); err == nil {
		err = serr
	}
	d.wg.Wait()
	return err
}
