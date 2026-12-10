package onboard

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"github.com/bmcreations/gh-run-tap/internal/secret"
	"github.com/bmcreations/gh-run-tap/internal/sysexec"
	"github.com/bmcreations/gh-run-tap/plugins/gh-run-tap/skills"
)

type uninstallOpts struct {
	dryRun, nonInteractive, secret, skill, hooks, tunnel bool
}

type uninstallRun struct {
	e       *Env
	o       uninstallOpts
	st      State
	mgr     *manager
	ask     *prompter
	summary []string
	failed  bool
	// halted ends a dry run early, where the real run would fail.
	halted bool
}

// Uninstall runs gh-run-tap uninstall with args (slice 3 spec section
// 5.2). It reverses setup from the state file in the order hooks, service,
// skill, secret, state file.
func Uninstall(ctx context.Context, e *Env, args []string) int {
	var o uninstallOpts
	fs := flag.NewFlagSet("uninstall", flag.ContinueOnError)
	fs.SetOutput(e.Stderr)
	fs.BoolVar(&o.dryRun, "dry-run", false, "print what uninstall would remove and change nothing")
	fs.BoolVar(&o.nonInteractive, "non-interactive", false, "ask nothing; remove the service and what a flag names")
	fs.BoolVar(&o.secret, "secret", false, "remove the webhook secret")
	fs.BoolVar(&o.skill, "skill", false, "remove the installed agent skill files")
	fs.BoolVar(&o.hooks, "hooks", false, "delete the webhooks setup created; adopted ones are left")
	fs.BoolVar(&o.tunnel, "tunnel", false, "remove the /webhook handler of the Tailscale Funnel setup started; an adopted one is left")
	if code := parseFlags(fs, args, e.Stderr); code >= 0 {
		return code
	}
	if !o.nonInteractive && !o.dryRun && !e.StdinTTY {
		return usageError(e.Stderr, "uninstall", "stdin is not a terminal; pass --non-interactive to run without prompts")
	}
	u := &uninstallRun{e: e, o: o, ask: newPrompter(ctx, e)}
	return u.run(ctx)
}

func (u *uninstallRun) interactive() bool { return !u.o.nonInteractive && !u.o.dryRun }

func (u *uninstallRun) note(format string, a ...any) {
	line := fmt.Sprintf(format, a...)
	if u.o.dryRun {
		line = "would: " + line
	}
	u.summary = append(u.summary, line)
}

func (u *uninstallRun) finish(ctx context.Context) int {
	if u.o.dryRun {
		fmt.Fprintln(u.e.Stdout, "dry run: nothing below has been done")
	}
	for _, l := range u.summary {
		fmt.Fprintln(u.e.Stdout, l)
	}
	switch {
	case ctx.Err() != nil:
		return interrupted(ctx)
	case u.failed:
		return ExitFailed
	}
	return ExitOK
}

func (u *uninstallRun) run(ctx context.Context) int {
	mgr, err := newManager(u.e)
	if err != nil {
		u.e.logf("gh-run-tap uninstall: %v", err)
		return ExitFailed
	}
	u.mgr = mgr
	if !u.o.dryRun {
		unlock, err := takeLock(u.e.lockPath())
		if err != nil {
			u.e.logf("gh-run-tap uninstall: %v", err)
			return ExitFailed
		}
		defer unlock()
	}
	st, exists, err := readState(u.e.statePath(), u.e.UID)
	if err != nil {
		u.e.logf("gh-run-tap uninstall: %v", err)
		return ExitFailed
	}
	u.st = st

	for _, step := range []func(context.Context){u.hooks, u.tunnel, u.service, u.skills, u.secretStep} {
		step(ctx)
		if ctx.Err() != nil || u.failed || u.halted {
			// Anything not yet reversed stays recorded.
			if exists && !u.o.dryRun {
				if err := writeState(u.e.statePath(), u.st); err != nil {
					u.e.logf("writing %s: %v", u.e.statePath(), err)
				}
			}
			return u.finish(ctx)
		}
	}
	u.stateFile(exists)
	return u.finish(ctx)
}

// hooks deletes the hooks setup created and lists the adopted ones, which
// it leaves on GitHub; stateFile drops their records once the run is done.
// A failed delete sets failed, which stops the run before the secret, so
// the hook still verifies and a later uninstall --hooks can retry it.
func (u *uninstallRun) hooks(ctx context.Context) {
	var created []int // indexes into u.st.Hooks
	for i, h := range u.st.Hooks {
		if h.Created {
			created = append(created, i)
			continue
		}
		u.note("hooks: left %s hook %d: setup adopted it and did not create it", target{scope: h.Scope, name: h.Target}, h.ID)
	}
	if len(created) == 0 {
		return
	}
	want := u.o.hooks
	if !want && u.interactive() {
		want = u.ask.ask(fmt.Sprintf("Delete the %d webhook(s) setup created?", len(created)), false)
		if ctx.Err() != nil {
			// The state file stays as it was.
			return
		}
	}
	if !want {
		for _, i := range created {
			h := u.st.Hooks[i]
			u.note("hooks: left %s hook %d (pass --hooks to delete it)", target{scope: h.Scope, name: h.Target}, h.ID)
		}
		return
	}
	path, err := ghPath(u.e)
	if err != nil {
		if u.o.dryRun {
			// The plan still prints; it says where the real run would stop.
			u.note("hooks: cannot delete the %d hook(s) setup created: %v. The real run would stop here, before the service and the secret", len(created), err)
			u.halted = true
			return
		}
		u.note("hooks: cannot delete the %d hook(s) setup created: %v", len(created), err)
		u.failed = true
		return
	}
	g := gh{e: u.e, path: path}
	// A dry run updates u.st as the real run would, without writing it, so
	// its state-file line matches what the real run does.
	gone := map[int]bool{}
	defer func() {
		kept := u.st.Hooks[:0:0]
		for i, h := range u.st.Hooks {
			if !gone[i] {
				kept = append(kept, h)
			}
		}
		u.st.Hooks = kept
	}()
	for _, i := range created {
		h := u.st.Hooks[i]
		t := target{scope: h.Scope, name: h.Target}
		switch {
		case ctx.Err() != nil:
			return
		case (h.Scope != scopeRepo && h.Scope != scopeOrg) || !validTarget(t) || h.ID <= 0:
			u.note("hooks: record %q/%d in %s is not a valid hook; fix or remove it by hand", h.Target, h.ID, u.e.statePath())
			u.failed = true
		case u.o.dryRun:
			u.note("hooks: run %s", describe(g.cmd("DELETE", hookPath(t, h.ID), nil)))
			gone[i] = true
		default:
			err := g.deleteHook(ctx, t, h.ID, u.st.PublicURL)
			if errors.Is(err, errHookNotFound) {
				// GitHub also sends 404 to a token that cannot manage the
				// hook, so only a hook list without it proves it gone.
				if err = g.hookGone(ctx, t, h.ID, u.st.PublicURL); err == nil {
					u.note("hooks: %s hook %d is already gone", t, h.ID)
					gone[i] = true
					continue
				}
			}
			if err != nil {
				u.note("hooks: deleting %s hook %d failed: %s; it stays recorded", t, h.ID, redactURL(err.Error(), u.st.PublicURL))
				u.failed = true
				continue
			}
			u.note("hooks: deleted %s hook %d", t, h.ID)
			gone[i] = true
		}
	}
}

// service unloads the unit and removes the unit file. On systemd a
// present unit file is always disabled, since a unit in a restart loop or
// stopped after a failure is not active but is still enabled, and its
// default.target.wants link would outlive the file.
func (u *uninstallRun) service(ctx context.Context) {
	m := u.mgr
	_, statErr := os.Lstat(m.path)
	present := statErr == nil
	loaded, err := m.loaded(ctx)
	if err != nil {
		u.e.logf("gh-run-tap uninstall: %v", err)
		u.failed = true
		return
	}
	if !present && !loaded {
		u.note("service: none installed")
		u.st.Service, u.st.ServiceSkipped = nil, false
		return
	}
	unload := loaded || (present && m.kind == kindSystemd)
	if u.o.dryRun {
		if unload {
			for _, c := range m.stopCmds() {
				u.note("service: run %s", describe(c))
			}
		}
		if present {
			u.note("service: remove %s", m.path)
		}
		for _, c := range m.afterRemoveCmds() {
			u.note("service: run %s", describe(c))
		}
		return
	}
	var stopErr error
	switch {
	case m.kind == kindSystemd && unload:
		stopErr = m.unload(ctx)
	case loaded:
		stopErr = m.stop(ctx)
	}
	if stopErr != nil {
		u.e.logf("gh-run-tap uninstall: stopping the service: %v", stopErr)
		u.failed = true
		return
	}
	if present {
		if err := os.Remove(m.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			u.e.logf("gh-run-tap uninstall: %v", err)
			u.failed = true
			return
		}
	}
	if err := m.afterRemove(ctx); err != nil {
		u.e.logf("%v", err)
	}
	u.st.Service, u.st.ServiceSkipped = nil, false
	u.note("service: stopped and removed %s", m.path)
}

// skills removes each recorded skill file whose hash still matches.
func (u *uninstallRun) skills(ctx context.Context) {
	if len(u.st.Skills) == 0 {
		return
	}
	want := u.o.skill
	if !want && u.interactive() {
		want = u.ask.ask(fmt.Sprintf("Remove the %d installed agent skill file(s)?", len(u.st.Skills)), false)
		if ctx.Err() != nil {
			return
		}
	}
	if !want {
		for _, s := range u.st.Skills {
			u.note("skill: left %s (pass --skill to remove it)", s.Path)
		}
		return
	}
	var kept []SkillState
	for _, s := range u.st.Skills {
		sum, err := fileSHA256(s.Path)
		switch {
		case errors.Is(err, os.ErrNotExist):
			u.note("skill: %s is already gone", s.Path)
		case err != nil:
			u.note("skill: left %s: %v", s.Path, err)
			kept = append(kept, s)
		case sum != s.SHA256:
			u.note("skill: left %s: it was edited after setup installed it", s.Path)
			kept = append(kept, s)
		case u.o.dryRun:
			u.note("skill: remove %s", s.Path)
		default:
			if err := os.Remove(s.Path); err != nil {
				u.note("skill: removing %s failed: %v", s.Path, err)
				kept = append(kept, s)
				u.failed = true
				continue
			}
			u.note("skill: removed %s", s.Path)
			// Remove the gh-run-tap directory that held the file when it
			// is now empty. rmdir(2) fails on a directory that still holds
			// files, and with ENOTDIR on a symlink, so a symlinked
			// directory and what it points at are left as they are.
			// os.Remove would unlink the symlink.
			if dir := filepath.Dir(s.Path); filepath.Base(dir) == skills.Name {
				_ = syscall.Rmdir(dir)
			}
		}
	}
	u.st.Skills = kept
}

// fileSHA256 hashes the regular file at p without following a symlink. A
// read error is returned rather than the hash of a partial read, so a
// caller leaves the file and reports it.
func fileSHA256(p string) (string, error) {
	f, err := os.OpenFile(p, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return "", err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return "", err
	}
	if !fi.Mode().IsRegular() {
		return "", errors.New("not a regular file")
	}
	return readerSHA256(f)
}

func readerSHA256(r io.Reader) (string, error) {
	h := sha256.New()
	if _, err := io.Copy(h, r); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// secretStep removes the secret when asked. Only the store the state
// file says setup created goes with --secret or a yes. Any other store
// holding a secret was made by hand: it needs a typed confirmation even
// with --secret, and under --non-interactive it is left and reported.
func (u *uninstallRun) secretStep(ctx context.Context) {
	stores, err := u.presentStores()
	if err != nil {
		// Unknown is not absent: a locked Keychain must not read as "no
		// secret" and clear what the state file records.
		u.e.logf("gh-run-tap uninstall: checking for the secret: %v", err)
		u.failed = true
		return
	}
	if len(stores) == 0 {
		u.note("secret: none stored")
		u.st.SecretStore, u.st.SecretCreated = "", false
		return
	}
	var own, foreign []string
	for _, s := range stores {
		if u.st.SecretCreated && s == u.st.SecretStore {
			own = append(own, s)
		} else {
			foreign = append(foreign, s)
		}
	}
	want := u.o.secret
	if !want && u.interactive() {
		want = u.ask.ask("Remove the webhook secret? Hooks that use it stop verifying.", false)
		if ctx.Err() != nil {
			return
		}
	}
	if !want {
		u.note("secret: left in %s (pass --secret to remove it)", storeList(stores))
		return
	}
	if !u.removeStores(own) {
		return
	}
	// What setup created is gone, or was gone already (or would be, in a
	// dry run).
	u.st.SecretStore, u.st.SecretCreated = "", false
	if len(foreign) == 0 {
		return
	}
	switch {
	case u.o.dryRun:
		u.note("secret: setup did not create the one in %s; uninstall would ask before removing it", storeList(foreign))
		return
	case !u.interactive():
		u.note("secret: left in %s: setup did not create it, and --non-interactive cannot confirm removing it", storeList(foreign))
		return
	}
	yes := u.ask.ask(fmt.Sprintf("setup did not create the secret in %s. Remove it anyway?", storeList(foreign)), false)
	if ctx.Err() != nil {
		return
	}
	if !yes {
		u.note("secret: left in %s", storeList(foreign))
		return
	}
	u.removeStores(foreign)
}

// removeStores deletes the secret from each store, or plans it under
// --dry-run. It reports false after a failure.
func (u *uninstallRun) removeStores(stores []string) bool {
	for _, s := range stores {
		if u.o.dryRun {
			if s == StoreKeychain {
				u.note("secret: run %s", describe(keychainDeleteCmd()))
			} else {
				u.note("secret: remove %s", u.e.secretPath())
			}
			continue
		}
		var err error
		if s == StoreKeychain {
			err = u.e.keychain().Delete()
			if errors.Is(err, secret.ErrNotFound) {
				err = nil
			}
		} else {
			err = os.Remove(u.e.secretPath())
			if errors.Is(err, os.ErrNotExist) {
				err = nil
			}
		}
		if err != nil {
			u.e.logf("gh-run-tap uninstall: removing the secret from %s: %v", storeName(s), err)
			u.failed = true
			return false
		}
		u.note("secret: removed from %s", storeName(s))
	}
	return true
}

// presentStores lists the stores that hold a secret, using only queries
// that do not read the value. A query that fails is an error, not an
// absent secret.
func (u *uninstallRun) presentStores() ([]string, error) {
	var out []string
	if u.e.GOOS == "darwin" {
		ok, err := u.e.keychain().Exists()
		if err != nil {
			return nil, fmt.Errorf("querying the Keychain: %w", err)
		}
		if ok {
			out = append(out, StoreKeychain)
		}
	}
	switch _, err := os.Lstat(u.e.secretPath()); {
	case err == nil:
		out = append(out, StoreFile)
	case !errors.Is(err, os.ErrNotExist):
		return nil, err
	}
	return out, nil
}

func storeList(stores []string) string {
	if len(stores) == 2 {
		return storeName(stores[0]) + " and " + storeName(stores[1])
	}
	return storeName(stores[0])
}

// stateFile removes setup.json, or keeps it with what is still recorded
// when uninstall left something setup created.
func (u *uninstallRun) stateFile(exists bool) {
	if !exists {
		return
	}
	// Adopted hooks were never setup's to remove: their records go now that
	// the run is done.
	var hooks []HookState
	for _, h := range u.st.Hooks {
		if h.Created {
			hooks = append(hooks, h)
		}
	}
	u.st.Hooks = hooks
	// A refusal is about a hook setup never got to create, so there is
	// nothing left for D10 to report once setup is undone.
	u.st.HookRefusals = nil
	// So is an adopted Funnel. One setup started and uninstall left stays
	// recorded, so a later uninstall --tunnel can remove it.
	if !u.st.Tunnel.StartedBySetup {
		u.st.Tunnel = TunnelState{}
	}
	keep := u.st.SecretCreated || len(u.st.Skills) > 0 || len(u.st.Hooks) > 0 || u.st.Tunnel.StartedBySetup
	switch {
	case u.o.dryRun && keep:
		u.note("state: keep %s for what is left", u.e.statePath())
	case u.o.dryRun:
		u.note("state: remove %s", u.e.statePath())
	case keep:
		if err := writeState(u.e.statePath(), u.st); err != nil {
			u.e.logf("gh-run-tap uninstall: %v", err)
			u.failed = true
			return
		}
		u.note("state: kept %s for what is left", u.e.statePath())
	default:
		if err := os.Remove(u.e.statePath()); err != nil && !errors.Is(err, os.ErrNotExist) {
			u.e.logf("gh-run-tap uninstall: %v", err)
			u.failed = true
			return
		}
		u.note("state: removed %s", u.e.statePath())
	}
}

// keychainDeleteCmd is the call Keychain.Delete makes, for the dry-run
// plan.
func keychainDeleteCmd() sysexec.Cmd {
	return sysexec.Cmd{Path: secret.SecurityPath, Args: []string{"delete-generic-password", "-s", secret.KeychainService, "-a", secret.KeychainAccount}}
}
