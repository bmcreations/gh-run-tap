// Package daemon wires the receiver, hub and socket into gh-run-tap serve.
package daemon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/receiver"
	"github.com/bmcreations/gh-run-tap/internal/reconcile"
	"github.com/bmcreations/gh-run-tap/internal/secret"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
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
	// StatePath is the state file (slice 4 spec section 3.1). Empty turns
	// persistence off.
	StatePath string
	// GH is gh's absolute path (slice 4 spec section 4.1). Empty turns
	// reconciliation off.
	GH string
	// Environ is the environment gh's allowlist is taken from; nil means
	// this process's.
	Environ []string
	Logger  *slog.Logger
	Now     func() time.Time

	hooks hooks
}

// Daemon is a running receiver plus socket.
type Daemon struct {
	Hub  *hub.Hub
	addr net.Addr
	http *http.Server
	sock *tapsock.Server

	log       *slog.Logger
	statePath string
	write     func(path string, b []byte) error
	step      time.Duration

	// saveMu serializes writes of the state file; saveFailing is true
	// while the newest write failed.
	saveMu      sync.Mutex
	saveFailing bool

	// The reconciler, when on: its cancel and a channel closed when its
	// loop has returned.
	rec       *reconcile.Reconciler
	recCancel context.CancelFunc
	recDone   chan struct{}

	stop      chan struct{}
	wg        sync.WaitGroup
	errs      chan error
	closeOnce sync.Once
	closeErr  error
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

	h := hub.New(cfg.Now)
	ln, err := receiver.Listen(cfg.Port)
	if err != nil {
		return nil, fmt.Errorf("listen on 127.0.0.1:%d: %w", cfg.Port, err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	hosts := append([]string{
		"127.0.0.1:" + strconv.Itoa(port),
		"localhost:" + strconv.Itoa(port),
	}, cfg.AllowHosts...)

	sock, err := tapsock.Listen(cfg.SocketPath, h, log)
	if err != nil {
		ln.Close()
		return nil, fmt.Errorf("socket %s: %w", cfg.SocketPath, err)
	}

	// tapsock.Listen has checked the directory and taken the instance
	// lock, so a second daemon fails above without touching a live
	// daemon's files. Nothing is served until the Serve calls below, so
	// the first delivery still meets the restored dedupe set.
	if cfg.StatePath == "" {
		h.SetPersist(hub.PersistStatus{Loaded: hub.LoadedOff})
	} else {
		uid := os.Getuid()
		if cfg.hooks.uid != nil {
			uid = *cfg.hooks.uid
		}
		h.SetPersist(loadState(cfg.StatePath, uid, h, log))
	}
	d := &Daemon{
		Hub:  h,
		addr: ln.Addr(),
		http: receiver.NewServer(receiver.NewHandler(cfg.Secret, hosts, h, log), log),
		sock: sock,
		log:  log,
		stop: make(chan struct{}),
		errs: make(chan error, 2),

		statePath: cfg.StatePath,
		write:     writeState,
		step:      StepTimeout,
	}
	if cfg.hooks.write != nil {
		d.write = cfg.hooks.write
	}
	if cfg.hooks.step > 0 {
		d.step = cfg.hooks.step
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
	if d.statePath != "" {
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			d.flush(cfg.hooks.tick, cfg.hooks.afterTick)
		}()
	}
	if cfg.GH == "" {
		h.SetReconcile(hub.ReconcileReport{State: reconcile.StateOff})
	} else {
		d.startReconciler(cfg)
	}
	log.Info("gh-run-tap serve started", "addr", ln.Addr().String(), "socket", cfg.SocketPath, "allow_hosts", hosts)
	return d, nil
}

// Addr returns the receiver's listen address.
func (d *Daemon) Addr() net.Addr { return d.addr }

// SocketPath returns the socket the daemon listens on.
func (d *Daemon) SocketPath() string { return d.sock.Path() }

// Errors reports a listener that stopped on its own.
func (d *Daemon) Errors() <-chan error { return d.errs }

// Close shuts the daemon down in the order of slice 4 spec section 3.4,
// giving each step its own deadline (StepTimeout) so the whole stays
// under three of them, half of launchd's 30 s:
//
//  1. Stop intake: http.Shutdown lets in-flight deliveries finish. At the
//     deadline the remaining connections are closed.
//  2. Write the final snapshot, dirty or not, so a delivery GitHub already
//     got a 2xx for survives the restart.
//  3. Close the hub's sinks and the socket, and wait for every goroutine.
//
// A step that overruns is logged and the next one starts. Close returns
// the first error; calling it again returns the same one.
func (d *Daemon) Close() error {
	d.closeOnce.Do(func() { d.closeErr = d.shutdown() })
	return d.closeErr
}

func (d *Daemon) shutdown() error {
	close(d.stop)
	var errs []error

	// Step 1. Cancelling the reconciler kills a gh call in flight; Stop
	// makes sure nothing it returns reaches the hub after this point.
	if d.rec != nil {
		d.recCancel()
	}
	if err := d.runStep("stop intake", d.stopIntake); err != nil {
		errs = append(errs, err)
		d.http.Close()
	}

	// Step 2. Intake has stopped, so the snapshot holds every delivery
	// the receiver answered.
	if d.statePath != "" {
		if err := d.runStep("final snapshot", func(context.Context) error { return d.save() }); err != nil {
			errs = append(errs, err)
		}
	}

	// Step 3.
	if err := d.runStep("close", func(context.Context) error {
		d.Hub.Close()
		err := d.sock.Close()
		d.wg.Wait()
		return err
	}); err != nil {
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return errs[0]
	}
	return nil
}

// stopIntake is step 1: http.Shutdown and the reconciler's exit, at once.
func (d *Daemon) stopIntake(ctx context.Context) error {
	if d.rec == nil {
		return d.http.Shutdown(ctx)
	}
	stopped := make(chan struct{})
	go func() {
		d.rec.Stop()
		<-d.recDone
		close(stopped)
	}()
	err := d.http.Shutdown(ctx)
	select {
	case <-stopped:
	case <-ctx.Done():
		if err == nil {
			err = ctx.Err()
		}
	}
	return err
}

func (d *Daemon) startReconciler(cfg Config) {
	env := cfg.Environ
	if env == nil {
		env = os.Environ()
	}
	runner := cfg.hooks.runner
	if runner == nil {
		runner = sysexec.Exec{}
	}
	d.rec = reconcile.New(reconcile.Config{
		Hub: d.Hub, GH: cfg.GH, Runner: runner, Environ: env, Log: d.log, Now: cfg.Now,
		Tick: cfg.hooks.pollTick, AfterCycle: cfg.hooks.afterPoll,
	})
	ctx, cancel := context.WithCancel(context.Background())
	d.recCancel, d.recDone = cancel, make(chan struct{})
	// Not in d.wg: a gh call that ignores the cancel must not hold step 3.
	// Step 1 waits for it within its own deadline.
	go func() {
		defer close(d.recDone)
		d.rec.Run(ctx)
	}()
}

// runStep runs f with a d.step deadline and returns at the deadline even
// when f does not; f then finishes in the background.
func (d *Daemon) runStep(name string, f func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), d.step)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- f(ctx) }()
	var err error
	select {
	case err = <-done:
	case <-ctx.Done():
		err = ctx.Err()
	}
	if errors.Is(err, context.DeadlineExceeded) {
		d.log.Warn("shutdown step overran its deadline; starting the next step", "step", name, "deadline", d.step.String())
	}
	if err != nil {
		return fmt.Errorf("shutdown %s: %w", name, err)
	}
	return nil
}
