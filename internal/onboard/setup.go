package onboard

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/privdir"
	"github.com/bmcreations/gh-run-tap/internal/secret"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
)

// SecretBytes is how many random bytes a new secret holds: 64 hex
// characters, twice the daemon's minimum (section 10).
const SecretBytes = 32

type setupOpts struct {
	dryRun, nonInteractive, noService bool
	// noReconcile is --no-reconcile: the unit runs serve without --gh.
	noReconcile bool
	secretStore string
	port        int
	socket      string
	// publicURL is --public-url in canonical form.
	publicURL  string
	allowTrial bool
	targets    []target
	// skill and skillDirs are --skill and --skill-dir (S8).
	skill     bool
	skillDirs []string
	// startTunnel is --start-tunnel (S5), or tailscale after a typed y.
	startTunnel string
}

type multi []string

func (m *multi) String() string     { return strings.Join(*m, ",") }
func (m *multi) Set(v string) error { *m = append(*m, v); return nil }

// usageError prints a usage error and returns ExitUsage.
func usageError(w io.Writer, cmd, format string, a ...any) int {
	fmt.Fprintf(w, "gh-run-tap %s: %s\n", cmd, fmt.Sprintf(format, a...))
	return ExitUsage
}

// parseFlags parses args and refuses positional arguments.
func parseFlags(fs *flag.FlagSet, args []string, w io.Writer) int {
	if err := fs.Parse(args); err != nil {
		return ExitUsage
	}
	if fs.NArg() > 0 {
		return usageError(w, fs.Name(), "unexpected argument %q", fs.Arg(0))
	}
	return -1
}

func parseSetup(e *Env, args []string) (setupOpts, int) {
	var o setupOpts
	fs := flag.NewFlagSet("setup", flag.ContinueOnError)
	fs.SetOutput(e.Stderr)
	fs.BoolVar(&o.dryRun, "dry-run", false, "print what setup would do and change nothing")
	fs.BoolVar(&o.nonInteractive, "non-interactive", false, "ask nothing; run only the secret and service steps and the steps a flag names")
	fs.StringVar(&o.secretStore, "secret-store", "", "keychain or file (default keychain on macOS, file on Linux)")
	fs.BoolVar(&o.noService, "no-service", false, "skip the background service")
	fs.BoolVar(&o.noReconcile, "no-reconcile", false, "run the service without --gh, so the daemon does not poll GitHub")
	fs.IntVar(&o.port, "port", DefaultPort, "loopback port the daemon listens on")
	fs.StringVar(&o.socket, "socket", "", "daemon socket path (default ~/.gh-run-tap/tap.sock)")
	var rawURL string
	var repos, orgs multi
	fs.StringVar(&rawURL, "public-url", "", "public webhook URL, https://<host>/webhook")
	fs.BoolVar(&o.allowTrial, "allow-trial-url", false, "register a webhook against a trycloudflare.com or smee.io URL")
	fs.Var(&repos, "repo", "create a webhook on owner/name (repeatable)")
	fs.Var(&orgs, "org", "create a webhook on an organization")
	var skillDirs multi
	fs.BoolVar(&o.skill, "skill", false, "install the agent skill to ~/.agents/skills")
	fs.Var(&skillDirs, "skill-dir", "also install the agent skill into this skills directory (repeatable)")
	fs.StringVar(&o.startTunnel, "start-tunnel", "", "publish /webhook with a tunnel: tailscale (Funnel on port 443)")
	code := parseFlags(fs, args, e.Stderr)
	if code >= 0 {
		return o, code
	}
	if o.startTunnel != "" && o.startTunnel != TunnelTailscale {
		return o, usageError(e.Stderr, "setup", "--start-tunnel must be %s, not %q", TunnelTailscale, o.startTunnel)
	}
	if rawURL != "" {
		u, err := parsePublicURL(rawURL)
		if err != nil {
			return o, usageError(e.Stderr, "setup", "--public-url: %v", err)
		}
		o.publicURL = u
	}
	if len(orgs) > 1 {
		return o, usageError(e.Stderr, "setup", "--org may be given once")
	}
	for _, r := range repos {
		t := target{scope: scopeRepo, name: r}
		if !validTarget(t) {
			return o, usageError(e.Stderr, "setup", "--repo %q is not owner/name", r)
		}
		o.targets = append(o.targets, t)
	}
	for _, n := range orgs {
		t := target{scope: scopeOrg, name: n}
		if !validTarget(t) {
			return o, usageError(e.Stderr, "setup", "--org %q is not an organization name", n)
		}
		o.targets = append(o.targets, t)
	}
	if len(o.targets) > MaxTargets {
		return o, usageError(e.Stderr, "setup", "%d targets; --repo and --org take at most %d together", len(o.targets), MaxTargets)
	}
	switch o.secretStore {
	case "":
	case StoreKeychain:
		if e.GOOS != "darwin" {
			return o, usageError(e.Stderr, "setup", "--secret-store keychain is macOS only")
		}
	case StoreFile:
	default:
		return o, usageError(e.Stderr, "setup", "--secret-store must be keychain or file, not %q", o.secretStore)
	}
	if o.port < 1 || o.port > 65535 {
		return o, usageError(e.Stderr, "setup", "--port %d is out of range", o.port)
	}
	for _, d := range skillDirs {
		if !filepath.IsAbs(d) {
			return o, usageError(e.Stderr, "setup", "--skill-dir %q must be an absolute path", d)
		}
		o.skillDirs = append(o.skillDirs, filepath.Clean(d))
	}
	if o.socket != "" && !filepath.IsAbs(o.socket) {
		return o, usageError(e.Stderr, "setup", "--socket must be an absolute path")
	}
	if !o.nonInteractive && !o.dryRun && !e.StdinTTY {
		return o, usageError(e.Stderr, "setup", "stdin is not a terminal; pass --non-interactive to run without prompts")
	}
	return o, -1
}

// setupRun is one run of setup.
type setupRun struct {
	e       *Env
	o       setupOpts
	mgr     *manager
	bin     string
	st      State
	ask     *prompter
	summary []string
	// restart makes S4 restart a unit that is otherwise in place, after S2
	// moved the secret to the file.
	restart bool
	// urlChanged is set when S3 recorded a new public URL.
	urlChanged bool
	// hooksFailed is set when S6 or S7 failed for any target.
	hooksFailed bool
	// skillFailed is set when S8 could not write a skill file, or found a
	// target it cannot use when the skill was asked for.
	skillFailed bool
	// tunnel is S1's tailscale probe, nil when S5 does not run.
	tunnel *tunnelProbe
	// tunnelFailed is set when S5 could not start or check the Funnel. S6
	// is then skipped (section 4.2).
	tunnelFailed bool
}

// Setup runs gh-run-tap setup with args (slice 3 spec section 4). A
// cancelled ctx is a signal: the current step finishes or rolls back and
// Setup returns 130, or 143 when the cause is ErrSIGTERM.
func Setup(ctx context.Context, e *Env, args []string) int {
	o, code := parseSetup(e, args)
	if code >= 0 {
		return code
	}
	s := &setupRun{e: e, o: o, ask: newPrompter(ctx, e)}
	return s.run(ctx)
}

func (s *setupRun) interactive() bool { return !s.o.nonInteractive && !s.o.dryRun }

func (s *setupRun) note(format string, a ...any) {
	s.summary = append(s.summary, fmt.Sprintf(format, a...))
}

func (s *setupRun) plan(format string, a ...any) {
	fmt.Fprintf(s.e.Stdout, format+"\n", a...)
}

func (s *setupRun) fail(format string, a ...any) int {
	s.e.logf("gh-run-tap setup: "+format, a...)
	s.printSummary()
	return ExitFailed
}

// stopped ends the run after a signal: the summary so far, then 130 or
// 143.
func (s *setupRun) stopped(ctx context.Context) int {
	s.printSummary()
	return interrupted(ctx)
}

func (s *setupRun) printSummary() {
	for _, l := range s.summary {
		fmt.Fprintln(s.e.Stdout, l)
	}
}

func (s *setupRun) saveState() error {
	if s.o.dryRun {
		return nil
	}
	if err := writeState(s.e.statePath(), s.st); err != nil {
		return fmt.Errorf("writing %s: %v", s.e.statePath(), err)
	}
	return nil
}

func (s *setupRun) run(ctx context.Context) int {
	// S1: preflight.
	mgr, err := newManager(s.e)
	if err != nil {
		return s.fail("%v", err)
	}
	s.mgr = mgr
	if s.bin, err = resolveBinary(s.e); err != nil {
		return s.fail("%v", err)
	}
	if !s.o.dryRun {
		unlock, err := takeLock(s.e.lockPath())
		if err != nil {
			return s.fail("%v", err)
		}
		defer unlock()
	}
	st, _, err := readState(s.e.statePath(), s.e.UID)
	if err != nil {
		return s.fail("%v", err)
	}
	s.st = st
	if code := s.checkTargets(); code >= 0 {
		return code
	}
	if code := s.tunnelPreflight(ctx); code >= 0 {
		return code
	}
	if s.o.dryRun {
		s.plan("dry run: nothing below has been done")
	}

	// S2: secret.
	if code := s.secretStep(ctx); code != ExitOK {
		return code
	}
	if ctx.Err() != nil {
		s.printSummary()
		return interrupted(ctx)
	}

	// S5: Tailscale Funnel, only with --start-tunnel tailscale or a typed
	// y. It runs before S3, so S3 records the Funnel's URL only once the
	// Funnel serves it.
	if code := s.tunnelStep(ctx); code != ExitOK {
		return code
	}
	if ctx.Err() != nil {
		s.printSummary()
		return interrupted(ctx)
	}

	// S3: public URL. A failed S5 leaves the saved URL and allow-hosts as
	// they were.
	if s.tunnelFailed {
		s.note("public URL: unchanged; the Funnel did not start")
	} else if code := s.publicURLStep(ctx); code != ExitOK {
		return code
	}

	// S4: service. --no-service is recorded, so doctor reports the
	// missing unit as skipped rather than failed.
	if s.o.noService {
		if s.st.Service == nil && !s.st.ServiceSkipped {
			s.st.ServiceSkipped = true
			if err := s.saveState(); err != nil {
				return s.fail("%v", err)
			}
		}
		s.note("service: skipped (--no-service); start gh-run-tap serve yourself")
	} else if code := s.serviceStep(ctx); code != ExitOK {
		return code
	}
	if ctx.Err() != nil {
		s.printSummary()
		return interrupted(ctx)
	}

	// S5, second half: point a Funnel setup started at a new --port, now
	// that the daemon listens there.
	if code := s.tunnelMoveStep(ctx); code != ExitOK {
		return code
	}
	if ctx.Err() != nil {
		s.printSummary()
		return interrupted(ctx)
	}

	// S6 and S7: webhooks, last, so a failed run never leaves GitHub
	// posting to a receiver that is not there. A failed S5 skips them.
	if s.tunnelFailed {
		if len(s.o.targets) > 0 {
			s.hookFail("webhooks: not created: the Funnel did not start")
		} else if s.interactive() {
			s.note("webhooks: skipped; the Funnel did not start")
		}
	} else if code := s.hooksStep(ctx); code != ExitOK {
		return code
	}
	if ctx.Err() != nil {
		s.printSummary()
		return interrupted(ctx)
	}

	// S8: agent skill.
	s.skillStep(ctx)
	if ctx.Err() != nil {
		s.printSummary()
		return interrupted(ctx)
	}

	// S9: doctor. A dry run stops at the plan: doctor reads the secret
	// with security find-generic-password -w, which is not on the
	// read-only probe list of section 4.1.
	if s.o.dryRun {
		s.printSummary()
		s.plan("would run: gh-run-tap doctor")
		return ExitOK
	}
	s.printSummary()
	fmt.Fprintln(s.e.Stdout)
	rep := runDoctor(ctx, s.e, doctorOpts{socket: s.o.socket})
	rep.writeText(s.e.Stdout)
	if !rep.OK || s.hooksFailed || s.skillFailed || s.tunnelFailed {
		return ExitFailed
	}
	return ExitOK
}

// resolveBinary picks the path a unit runs (section 4.4): the PATH entry
// when it is the same file as the running executable, else the
// executable's own path. A binary under a temporary directory is
// refused, since go run and test builds live there and vanish. Both the
// path and the directory are compared as given and with symlinks
// resolved, so /tmp matches /private/tmp on macOS.
func resolveBinary(e *Env) (string, error) {
	exe, err := e.Executable()
	if err != nil {
		return "", fmt.Errorf("finding this binary: %v", err)
	}
	bin := exe
	if p, err := e.LookPath("gh-run-tap"); err == nil {
		if abs, err := filepath.Abs(p); err == nil && sameFile(abs, exe) {
			bin = abs
		}
	}
	if !filepath.IsAbs(bin) {
		return "", fmt.Errorf("the binary path %s is not absolute", bin)
	}
	for _, dir := range e.TempDirs {
		if dir == "" {
			continue
		}
		for _, p := range []string{bin, realPath(bin)} {
			for _, d := range []string{filepath.Clean(dir), realPath(dir)} {
				if within(p, d) {
					return "", fmt.Errorf("refusing to install %s as a service: it is under the temporary directory %s. Install gh-run-tap (brew install bmcreations/tap/gh-run-tap or go install) and run setup from that binary", bin, dir)
				}
			}
		}
	}
	return bin, nil
}

func sameFile(a, b string) bool {
	fa, err := os.Stat(a)
	if err != nil {
		return false
	}
	fb, err := os.Stat(b)
	return err == nil && os.SameFile(fa, fb)
}

func realPath(p string) string {
	if p == "" {
		return ""
	}
	if r, err := filepath.EvalSymlinks(p); err == nil {
		return r
	}
	return filepath.Clean(p)
}

func within(p, dir string) bool {
	rel, err := filepath.Rel(dir, p)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, "../") && !filepath.IsAbs(rel)
}

// takeLock takes ~/.gh-run-tap/setup.lock, so two setup runs never
// interleave. The kernel drops the lock when the process exits.
func takeLock(path string) (func(), error) {
	if err := privdir.Ensure(filepath.Dir(path)); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("another gh-run-tap setup or uninstall is running (%s is held)", path)
		}
		return nil, err
	}
	return func() { f.Close() }, nil
}

// ---- S2: secret -------------------------------------------------------

func (s *setupRun) defaultStore() string {
	if s.o.secretStore != "" {
		return s.o.secretStore
	}
	if s.e.GOOS == "darwin" {
		return StoreKeychain
	}
	return StoreFile
}

func storeName(store string) string {
	if store == StoreKeychain {
		return "the Keychain"
	}
	return "~/.gh-run-tap/secret"
}

// keychainWriteCmd is the security -i call Write makes, for the dry-run
// plan. The value is shown as <redacted>.
func keychainWriteCmd() (sysexec.Cmd, string) {
	return sysexec.Cmd{Path: secret.SecurityPath, Args: []string{"-i"}},
		"add-generic-password -s " + secret.KeychainService + " -a " + secret.KeychainAccount + " -w <redacted>"
}

func (s *setupRun) secretStep(ctx context.Context) int {
	if s.o.dryRun {
		return s.secretPlan()
	}
	kc, kerr := s.e.keychain().Lookup()
	fv, ferr := s.e.secretFile().Lookup()
	kcOK := kerr == nil && secret.Check(kc) == nil
	fileOK := ferr == nil && secret.Check(fv) == nil

	switch {
	case ferr != nil && !errors.Is(ferr, secret.ErrNotFound):
		// A refused file (symlink, owner, modes) is never replaced.
		return s.fail("%v", ferr)
	case ferr == nil && !fileOK:
		return s.fail("the secret in %s is shorter than %d characters; setup never replaces a secret", s.e.secretPath(), secret.MinLen)
	case kerr == nil && !kcOK:
		return s.fail("the Keychain secret is shorter than %d characters; setup never replaces a secret", secret.MinLen)
	}

	if kcOK && !fileOK && s.o.secretStore == StoreFile {
		return s.moveToFile(ctx, kc)
	}
	if kcOK || fileOK {
		store := StoreKeychain
		if !kcOK {
			store = StoreFile
		}
		if kcOK && fileOK {
			s.note("secret: already stored in the Keychain and in the file; doctor warns about two sources")
		} else {
			s.note("secret: already stored in %s", storeName(store))
		}
		if s.o.secretStore != "" && s.o.secretStore != store && !(kcOK && fileOK) {
			s.note("secret: --secret-store %s ignored; setup never moves a stored secret there", s.o.secretStore)
		}
		if s.st.SecretStore == "" {
			s.st.SecretStore = store
		}
		if err := s.saveState(); err != nil {
			return s.fail("%v", err)
		}
		return ExitOK
	}
	if kerr != nil && !errors.Is(kerr, secret.ErrNotFound) {
		// Load would report this error too; a second secret is never
		// created while the Keychain cannot be read.
		return s.fail("%v; setup does not create a secret while the Keychain cannot be read", kerr)
	}
	if s.e.Getenv(secret.EnvVar) != "" {
		return s.fail("%s is set, but no stored source holds a secret, and the service never sees this shell's environment. "+
			"Store that value with mode 0600 in %s, or unset %s to let setup generate one", secret.EnvVar, s.e.secretPath(), secret.EnvVar)
	}

	store := s.defaultStore()
	if s.interactive() {
		yes := s.ask.ask(fmt.Sprintf("Generate a webhook secret and store it in %s?", storeName(store)), true)
		if ctx.Err() != nil {
			return s.stopped(ctx)
		}
		if !yes {
			s.note("secret: skipped; the daemon cannot start without one")
			return ExitOK
		}
	}
	return s.createSecret(store)
}

func (s *setupRun) createSecret(store string) int {
	raw := make([]byte, SecretBytes)
	if _, err := io.ReadFull(s.e.Rand, raw); err != nil {
		return s.fail("generating a secret: %v", err)
	}
	value := hex.EncodeToString(raw)
	s.e.logf("storing a new webhook secret in %s", storeName(store))
	var err error
	if store == StoreKeychain {
		err = s.e.keychain().Write(value)
	} else {
		err = writeSecretFile(s.e.secretFile(), value)
	}
	if err != nil {
		if !errors.Is(err, secret.ErrExists) {
			s.removeSecret(store)
		}
		return s.fail("storing the secret in %s: %v", storeName(store), err)
	}
	// Read it back the way the daemon will, so the daemon and a hook
	// made later hold the same value.
	got, err := s.e.storedSecret()
	if err != nil || got != value {
		s.removeSecret(store)
		if err == nil {
			err = errors.New("another source returned a different value")
		}
		return s.fail("reading the new secret back failed, so it was removed: %v", err)
	}
	s.st.SecretStore = store
	s.st.SecretCreated = true
	if err := s.saveState(); err != nil {
		return s.fail("%v", err)
	}
	s.note("secret: created in %s", storeName(store))
	return ExitOK
}

// writeSecretFile is secret.File.Write. Tests replace it to fail after a
// partial write.
var writeSecretFile = func(f secret.File, value string) error { return f.Write(value) }

// removeSecret undoes this run's write to store.
func (s *setupRun) removeSecret(store string) {
	if store == StoreKeychain {
		if ok, err := s.e.keychain().Exists(); err == nil && ok {
			if err := s.e.keychain().Delete(); err != nil {
				s.e.logf("removing the Keychain item this run wrote failed: %v", err)
			}
		}
		return
	}
	if err := os.Remove(s.e.secretPath()); err != nil && !errors.Is(err, os.ErrNotExist) {
		s.e.logf("removing %s failed: %v", s.e.secretPath(), err)
	}
}

// moveToFile copies the Keychain secret to the file, for a LaunchAgent
// that cannot read the Keychain (section 4.3, M2). The value is the same,
// so hooks keep working. The Keychain item is deleted when setup created
// it, and otherwise only on a typed confirmation.
func (s *setupRun) moveToFile(ctx context.Context, value string) int {
	if s.interactive() {
		yes := s.ask.ask("Copy the Keychain secret to ~/.gh-run-tap/secret and restart the daemon?", true)
		if ctx.Err() != nil {
			return s.stopped(ctx)
		}
		if !yes {
			s.note("secret: left in the Keychain")
			return ExitOK
		}
	}
	if err := writeSecretFile(s.e.secretFile(), value); err != nil {
		// The file did not exist before this run (S2 checked), so
		// anything there now is a partial write of this run.
		if !errors.Is(err, secret.ErrExists) {
			s.removeSecret(StoreFile)
		}
		return s.fail("copying the secret to %s: %v", s.e.secretPath(), err)
	}
	if got, err := s.e.secretFile().Lookup(); err != nil || got != value {
		os.Remove(s.e.secretPath())
		return s.fail("reading %s back failed, so it was removed", s.e.secretPath())
	}
	created := s.st.SecretCreated && s.st.SecretStore == StoreKeychain
	s.st.SecretStore = StoreFile
	if err := s.saveState(); err != nil {
		return s.fail("%v", err)
	}
	s.restart = true
	s.note("secret: copied from the Keychain to ~/.gh-run-tap/secret")
	del := created
	if !created {
		if s.interactive() {
			del = s.ask.ask("setup did not create the Keychain item. Delete it? It holds the same value as the file.", false)
			if ctx.Err() != nil {
				s.note("secret: the Keychain item is left; doctor warns about two sources")
				return s.stopped(ctx)
			}
		}
		if !del {
			s.note("secret: the Keychain item is left; doctor warns about two sources")
		}
	}
	if del {
		if err := s.e.keychain().Delete(); err != nil && !errors.Is(err, secret.ErrNotFound) {
			s.note("secret: deleting the Keychain item failed: %v", err)
		} else {
			s.note("secret: deleted the Keychain item")
		}
	}
	return ExitOK
}

// secretPlan is S2 under --dry-run: the Keychain existence query without
// -w and a read of the file, nothing else.
func (s *setupRun) secretPlan() int {
	kcExists := false
	if s.e.GOOS == "darwin" {
		ok, err := s.e.keychain().Exists()
		if err != nil {
			s.plan("secret: %v", err)
		}
		kcExists = ok
	}
	fv, ferr := s.e.secretFile().Lookup()
	fileExists := ferr == nil
	if ferr != nil && !errors.Is(ferr, secret.ErrNotFound) {
		s.plan("secret: %v", ferr)
		return ExitOK
	}
	switch {
	case kcExists && !fileExists && s.o.secretStore == StoreFile:
		s.plan("secret: would copy the Keychain secret to %s (mode 0600) and restart the daemon", s.e.secretPath())
		s.restart = true
	case kcExists:
		s.plan("secret: already stored in the Keychain")
	case fileExists && secret.Check(fv) == nil:
		s.plan("secret: already stored in %s", s.e.secretPath())
	case fileExists:
		s.plan("secret: %s holds a secret shorter than %d characters; setup would stop", s.e.secretPath(), secret.MinLen)
	case s.e.Getenv(secret.EnvVar) != "":
		s.plan("secret: %s is set but no stored source holds a secret; setup would stop", secret.EnvVar)
	default:
		store := s.defaultStore()
		s.plan("secret: would generate %d random bytes as %d hex characters", SecretBytes, 2*SecretBytes)
		if store == StoreKeychain {
			c, stdin := keychainWriteCmd()
			s.plan("  run %s with stdin: %s", describe(c), stdin)
		} else {
			s.plan("  write %s mode 0600: <redacted>", s.e.secretPath())
		}
		s.plan("  write %s mode 0600", s.e.statePath())
	}
	return ExitOK
}

// ---- S4: service ------------------------------------------------------

func (s *setupRun) unitSpec() UnitSpec {
	u := UnitSpec{Binary: s.bin, Port: s.o.port, LogFile: s.e.logPath(), AllowHosts: s.st.AllowHosts}
	if s.o.socket != "" && s.o.socket != s.e.defaultSocket() {
		u.Socket = s.o.socket
	}
	u.GH = unitGH(s.e, s.o.noReconcile)
	return u
}

func (s *setupRun) socket() string {
	if s.o.socket != "" {
		return s.o.socket
	}
	return s.e.defaultSocket()
}

func (s *setupRun) serviceStep(ctx context.Context) int {
	m := s.mgr
	u := s.unitSpec()
	want, err := m.render(u)
	if err != nil {
		return s.fail("rendering the service unit: %v", err)
	}
	old, rerr := os.ReadFile(m.path)
	hadOld := rerr == nil
	if rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
		return s.fail("reading %s: %v", m.path, rerr)
	}
	loaded, err := m.loaded(ctx)
	if err != nil {
		return s.fail("%v", err)
	}
	same := hadOld && bytes.Equal(old, want)

	if same && loaded && !s.restart {
		pctx, cancel := context.WithTimeout(ctx, ProbeTimeout)
		_, perr := s.e.Probe(pctx, s.socket())
		cancel()
		if perr == nil {
			s.recordService(u)
			if err := s.saveState(); err != nil {
				return s.fail("%v", err)
			}
			s.note("service: already running (%s, %s)", m.kind, m.path)
			return ExitOK
		}
		if s.o.dryRun {
			s.plan("service: %s is loaded but the socket does not answer; setup would wait %v for it", Label, ReadyTimeout)
			return ExitOK
		}
		// Loaded but silent: it may be starting or in its restart loop.
		// Nothing changed, so there is nothing to roll back.
		if err := s.waitReady(ctx, time.Time{}); err != nil {
			if ctx.Err() != nil {
				s.printSummary()
				return interrupted(ctx)
			}
			s.printLogTail()
			return s.fail("the service is loaded but the daemon does not answer on %s: %v", s.socket(), err)
		}
		s.recordService(u)
		if err := s.saveState(); err != nil {
			return s.fail("%v", err)
		}
		s.note("service: running (%s, %s)", m.kind, m.path)
		return ExitOK
	}

	replace := hadOld && !same
	if s.o.dryRun {
		return s.servicePlan(u, want, hadOld, same, loaded)
	}
	// confirm asks q at a terminal; elsewhere the step runs. A signal
	// during the prompt ends the run before anything changes.
	confirm := func(q string, def bool) (bool, int) {
		if !s.interactive() {
			return true, ExitOK
		}
		yes := s.ask.ask(q, def)
		if ctx.Err() != nil {
			return false, s.stopped(ctx)
		}
		return yes, ExitOK
	}
	switch {
	case replace:
		q := fmt.Sprintf("%s differs from what setup renders. Replace it and restart the daemon?%s", m.path, s.restartWarning())
		if yes, code := confirm(q, false); code != ExitOK {
			return code
		} else if !yes {
			s.note("service: left as is; doctor reports the drift")
			return ExitOK
		}
		s.e.logf("replacing %s: it differs from the rendered unit.%s", m.path, s.restartWarning())
	case loaded && s.restart:
		// S2 already asked to copy the secret and restart the daemon.
		if w := s.restartWarning(); w != "" {
			s.e.logf("restarting the daemon.%s", w)
		}
	case loaded:
		if yes, code := confirm(fmt.Sprintf("Write %s and restart the running daemon?%s", m.path, s.restartWarning()), false); code != ExitOK {
			return code
		} else if !yes {
			s.note("service: not restarted")
			return ExitOK
		}
	default:
		if yes, code := confirm(fmt.Sprintf("Install the background service at %s?", m.path), true); code != ExitOK {
			return code
		} else if !yes {
			s.note("service: skipped; start gh-run-tap serve yourself")
			return ExitOK
		}
	}
	return s.install(ctx, u, want, old, hadOld, same, loaded)
}

func (s *setupRun) recordService(u UnitSpec) {
	s.st.Service = &ServiceState{Kind: s.mgr.kind, UnitPath: s.mgr.path, Binary: u.Binary, Port: u.Port, Socket: u.Socket, NoReconcile: s.o.noReconcile}
	s.st.ServiceSkipped = false
}

// install stops a loaded unit, writes the new one, starts it and waits for
// the socket. On any failure it unloads the new unit, restores the
// previous file (and starts it again when it was running), prints the log
// tail and returns 1.
func (s *setupRun) install(ctx context.Context, u UnitSpec, want, old []byte, hadOld, same, loaded bool) int {
	m := s.mgr
	if loaded {
		if err := m.stop(ctx); err != nil {
			s.restartPrevious(ctx)
			return s.fail("stopping the running daemon: %v", err)
		}
	}
	rollback := func(cause error) int {
		s.e.logf("gh-run-tap setup: %v; rolling back the service step", cause)
		if err := m.unload(ctx); err != nil {
			s.e.logf("unloading the new unit: %v", err)
		}
		if !same {
			var err error
			if hadOld {
				err = privdir.WriteFile(m.path, old, 0o644, false)
			} else {
				err = os.Remove(m.path)
			}
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				s.e.logf("restoring %s: %v", m.path, err)
			}
			if err := m.afterRemove(ctx); err != nil {
				s.e.logf("%v", err)
			}
		}
		if hadOld && loaded {
			if err := m.start(ctx); err != nil {
				s.e.logf("starting the previous unit again: %v", err)
			}
		}
		s.printLogTail()
		if ctx.Err() != nil {
			s.printSummary()
			return interrupted(ctx)
		}
		return s.fail("the service step failed and was rolled back: %v", cause)
	}
	if !same {
		if err := privdir.WriteFile(m.path, want, 0o644, false); err != nil {
			return rollback(fmt.Errorf("writing %s: %v", m.path, err))
		}
	}
	started := s.e.Now()
	if err := m.start(ctx); err != nil {
		return rollback(err)
	}
	if err := s.waitReady(ctx, started); err != nil {
		return rollback(err)
	}
	s.recordService(u)
	if err := s.saveState(); err != nil {
		return s.fail("%v", err)
	}
	verb := "installed and running"
	if hadOld {
		verb = "restarted"
	}
	s.note("service: %s (%s, %s)", verb, m.kind, m.path)
	if m.kind == kindSystemd {
		s.note("service: a user unit stops at logout unless lingering is on; to keep it running, run: loginctl enable-linger")
	}
	return ExitOK
}

// restartPrevious runs after a failed stop, before anything is written,
// and starts the previous unit again unless it still runs. launchd can
// finish a bootout after stop gave up waiting for it, and a bootstrap
// fails while the job is still listed, so on launchd it waits up to
// ReadyTimeout more for the job to go before it bootstraps.
func (s *setupRun) restartPrevious(ctx context.Context) {
	m := s.mgr
	if m.kind == kindLaunchd {
		if !m.waitUnlisted(ctx) {
			s.e.logf("launchctl still lists %s; gh-run-tap doctor shows whether the daemon runs, and gh-run-tap setup starts it again", Label)
			return
		}
	} else if on, err := m.loaded(ctx); err != nil || on {
		return
	}
	if err := m.start(ctx); err != nil {
		s.e.logf("starting the previous unit again: %v", err)
	}
}

// waitReady polls the socket status every ReadyPoll, at most ReadyProbes
// times and ReadyTimeout in all: each probe's timeout is cut to the time
// left. A zero since accepts any daemon; otherwise the daemon must have
// started after since, so a daemon started by hand is not mistaken for
// the new one.
func (s *setupRun) waitReady(ctx context.Context, since time.Time) error {
	var last error = errors.New("no answer")
	deadline := s.e.Now().Add(ReadyTimeout)
	for i := 0; i < ReadyProbes; i++ {
		if i > 0 {
			left := deadline.Sub(s.e.Now())
			if left <= 0 {
				break
			}
			if err := s.e.Sleep(ctx, min(ReadyPoll, left)); err != nil {
				return err
			}
		}
		left := deadline.Sub(s.e.Now())
		if left <= 0 {
			break
		}
		pctx, cancel := context.WithTimeout(ctx, min(ProbeTimeout, left))
		st, err := s.e.Probe(pctx, s.socket())
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		switch {
		case err != nil:
			last = err
		case !since.IsZero() && st.StartedAt.Before(since.Add(-time.Second)):
			last = errors.New("the daemon answering on the socket started before this run; is one running outside the service?")
		default:
			return nil
		}
	}
	return fmt.Errorf("the daemon did not answer on %s within %v: %v", s.socket(), ReadyTimeout, last)
}

func (s *setupRun) printLogTail() {
	lines, err := tailLines(s.e.logPath(), LogTailLines)
	if err != nil || len(lines) == 0 {
		s.e.logf("no daemon log at %s", s.e.logPath())
		return
	}
	s.e.logf("last %d lines of %s:", len(lines), s.e.logPath())
	for _, l := range lines {
		s.e.logf("  %s", l)
	}
}

// tailLines returns the last n lines of path, reading at most 64 KiB.
func tailLines(path string, n int) ([]string, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	const max = 64 << 10
	off := fi.Size() - max
	if off < 0 {
		off = 0
	}
	b := make([]byte, fi.Size()-off)
	if _, err := f.ReadAt(b, off); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	lines := strings.Split(strings.TrimRight(string(b), "\n"), "\n")
	if off > 0 && len(lines) > 0 {
		lines = lines[1:] // the first line is cut
	}
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return lines, nil
}

func (s *setupRun) servicePlan(u UnitSpec, want []byte, hadOld, same, loaded bool) int {
	m := s.mgr
	if loaded {
		for _, c := range m.stopCmds() {
			s.plan("service: would run %s", describe(c))
		}
	}
	if !same {
		verb := "write"
		if hadOld {
			verb = "replace"
		}
		s.plan("service: would %s %s mode 0644:", verb, m.path)
		for _, l := range strings.Split(strings.TrimRight(string(want), "\n"), "\n") {
			s.plan("    %s", l)
		}
	}
	for _, c := range m.startCmds() {
		s.plan("service: would run %s", describe(c))
	}
	s.plan("service: would wait up to %v for %s to answer", ReadyTimeout, s.socket())
	if u.GH != "" {
		s.plan("  poll GitHub through gh while agents are subscribed")
	}
	s.plan("  write %s mode 0600", s.e.statePath())
	return ExitOK
}

// newLineReader wraps stdin for prompts; a nil reader reads nothing.
func newLineReader(r io.Reader) *bufio.Reader {
	if r == nil {
		r = strings.NewReader("")
	}
	return bufio.NewReader(r)
}
