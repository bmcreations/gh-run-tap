package onboard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/daemon"
	"github.com/bmcreations/gh-run-tap/internal/hub"
	"github.com/bmcreations/gh-run-tap/internal/secret"
)

// Check statuses.
const (
	StatusOK   = "ok"
	StatusWarn = "warn"
	StatusFail = "fail"
)

// AgentCommands are the commands D2 looks for in the binary's command
// table. A build without them still passes.
var AgentCommands = []string{"stream", "wait", "t3"}

// Check is one doctor line.
type Check struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Status string `json:"status"`
	Detail string `json:"detail"`
	Fix    string `json:"fix,omitempty"`
}

// Report is doctor's result and the shape of doctor --json.
type Report struct {
	OK     bool    `json:"ok"`
	Checks []Check `json:"checks"`
}

type doctorOpts struct {
	json, remote bool
	socket       string
}

// Doctor runs gh-run-tap doctor with args (slice 3 spec section 5.1). It
// is read-only and exits 0 unless a check failed. It runs D1 to D9, D10
// with --remote, then D11 and D12 (slice 4 spec section 6).
func Doctor(ctx context.Context, e *Env, args []string) int {
	var o doctorOpts
	fs := flag.NewFlagSet("doctor", flag.ContinueOnError)
	fs.SetOutput(e.Stderr)
	fs.BoolVar(&o.json, "json", false, "print the report as JSON")
	fs.StringVar(&o.socket, "socket", "", "daemon socket path (default: the one setup recorded, else ~/.gh-run-tap/tap.sock)")
	fs.BoolVar(&o.remote, "remote", false, "also check recorded webhooks on GitHub")
	if code := parseFlags(fs, args, e.Stderr); code >= 0 {
		return code
	}
	if o.socket != "" && !filepath.IsAbs(o.socket) {
		return usageError(e.Stderr, "doctor", "--socket must be an absolute path")
	}
	rep := runDoctor(ctx, e, o)
	if o.json {
		b, _ := json.MarshalIndent(rep, "", "  ")
		e.Stdout.Write(append(b, '\n'))
	} else {
		rep.writeText(e.Stdout)
	}
	if ctx.Err() != nil {
		return interrupted(ctx)
	}
	if !rep.OK {
		return ExitFailed
	}
	return ExitOK
}

func (r Report) writeText(w io.Writer) {
	for _, c := range r.Checks {
		fmt.Fprintf(w, "%-4s %s %s: %s\n", c.Status, c.ID, c.Name, c.Detail)
		if c.Fix != "" {
			fmt.Fprintf(w, "     fix: %s\n", c.Fix)
		}
	}
}

type doctor struct {
	e     *Env
	o     doctorOpts
	st    State
	stErr error
	mgr   *manager
}

func runDoctor(ctx context.Context, e *Env, o doctorOpts) Report {
	d := &doctor{e: e, o: o}
	d.st, _, d.stErr = readState(e.statePath(), e.UID)
	d.mgr, _ = newManager(e)
	status, d6 := d.daemon(ctx)
	checks := []Check{
		d.binary(),
		d.commands(),
		d.secret(),
		d.secretFile(),
		d.stateNote(d.service(ctx)),
		d6,
		d.receiver(status),
		d.publicURL(ctx),
		d.skill(),
	}
	if o.remote {
		checks = append(checks, d.hooks(ctx))
	}
	checks = append(checks, d.reconcile(status), d.stateFile(status))
	rep := Report{OK: true, Checks: checks}
	for _, c := range checks {
		if c.Status == StatusFail {
			rep.OK = false
		}
	}
	return rep
}

func (d *doctor) socket() string {
	switch {
	case d.o.socket != "":
		return d.o.socket
	case d.st.Service != nil && d.st.Service.Socket != "":
		return d.st.Service.Socket
	}
	return d.e.defaultSocket()
}

// D1: the binary, and whether the unit runs the same file.
func (d *doctor) binary() Check {
	c := Check{ID: "D1", Name: "binary", Status: StatusOK}
	exe, err := d.e.Executable()
	if err != nil {
		exe = "unknown path"
	}
	c.Detail = fmt.Sprintf("%s at %s", d.e.Build, exe)
	if d.mgr == nil {
		return c
	}
	b, err := os.ReadFile(d.mgr.path)
	if err != nil {
		c.Detail += "; no service unit"
		return c
	}
	bin, err := unitBinary(d.mgr.kind, b)
	if err != nil {
		c.Status, c.Fix = StatusWarn, "run gh-run-tap setup to render the unit again"
		c.Detail += fmt.Sprintf("; cannot read the program from %s: %v", d.mgr.path, err)
		return c
	}
	switch {
	case !regularFile(bin):
		c.Status = StatusFail
		c.Detail += fmt.Sprintf("; the unit runs %s, which does not exist", bin)
		c.Fix = "run gh-run-tap setup from the installed binary to point the unit at it"
	case exe != "unknown path" && !sameFile(bin, exe):
		c.Status = StatusWarn
		c.Detail += fmt.Sprintf("; the unit runs a different file, %s", bin)
		c.Fix = "run gh-run-tap setup from the binary the service should run"
	default:
		c.Detail += "; the unit runs this file"
	}
	return c
}

func regularFile(p string) bool {
	fi, err := os.Stat(p)
	return err == nil && fi.Mode().IsRegular()
}

// D2: which agent commands this build has. Informational only.
func (d *doctor) commands() Check {
	have := map[string]bool{}
	for _, c := range d.e.Commands {
		have[c] = true
	}
	var parts []string
	for _, c := range AgentCommands {
		if have[c] {
			parts = append(parts, c+" yes")
		} else {
			parts = append(parts, c+" no")
		}
	}
	return Check{ID: "D2", Name: "commands", Status: StatusOK, Detail: strings.Join(parts, ", ")}
}

// D3: a source holds a secret of valid length. It names the source and
// never the value.
func (d *doctor) secret() Check {
	c := Check{ID: "D3", Name: "secret"}
	type src struct {
		name string
		v    string
		err  error
	}
	srcs := []src{{name: secret.EnvVar}}
	if v := d.e.Getenv(secret.EnvVar); v != "" {
		srcs[0].v = v
	} else {
		srcs[0].err = secret.ErrNotFound
	}
	kv, kerr := d.e.keychain().Lookup()
	srcs = append(srcs, src{"the Keychain", kv, kerr})
	fv, ferr := d.e.secretFile().Lookup()
	srcs = append(srcs, src{d.e.secretPath(), fv, ferr})

	var found, short, broken []string
	for _, s := range srcs {
		switch {
		case s.err == nil && secret.Check(s.v) == nil:
			found = append(found, s.name)
		case s.err == nil:
			short = append(short, s.name)
		case !errors.Is(s.err, secret.ErrNotFound):
			broken = append(broken, fmt.Sprintf("%s: %v", s.name, s.err))
		}
	}
	switch {
	case len(short) > 0:
		c.Status = StatusFail
		c.Detail = fmt.Sprintf("the secret in %s is shorter than %d characters", strings.Join(short, " and "), secret.MinLen)
		c.Fix = "replace it with a longer value and update the webhook to match"
	case len(found) == 0 && len(broken) > 0:
		c.Status = StatusFail
		c.Detail = strings.Join(broken, "; ")
		c.Fix = "fix the source named above, or run gh-run-tap setup --secret-store file"
	case len(found) == 0:
		c.Status = StatusFail
		c.Detail = "no source holds a secret"
		c.Fix = "run gh-run-tap setup"
	case len(found) > 1:
		c.Status = StatusWarn
		c.Detail = fmt.Sprintf("found in %s; the daemon uses the first", strings.Join(found, " and "))
		c.Fix = "keep one source so a later change cannot split them"
	case found[0] == secret.EnvVar:
		c.Status = StatusWarn
		c.Detail = "found in " + secret.EnvVar + " only; the background service does not see this shell's environment"
		c.Fix = "store it in " + d.e.secretPath() + " with mode 0600, or run gh-run-tap setup after unsetting " + secret.EnvVar
	default:
		c.Status = StatusOK
		c.Detail = "found in " + found[0]
	}
	if len(broken) > 0 && c.Status != StatusFail {
		c.Detail += "; " + strings.Join(broken, "; ")
	}
	return c
}

// D4: owner and modes of ~/.gh-run-tap and the secret file.
func (d *doctor) secretFile() Check {
	c := Check{ID: "D4", Name: "secret file", Status: StatusOK}
	dir, file := d.e.dir(), d.e.secretPath()
	fi, err := os.Lstat(file)
	if errors.Is(err, os.ErrNotExist) {
		c.Detail = "no secret file"
		if di, err := os.Lstat(dir); err == nil {
			c.Detail += "; " + d.describeMode(dir, di)
		}
		return c
	}
	if err != nil {
		c.Status, c.Detail = StatusFail, err.Error()
		return c
	}
	var probs []string
	if p := d.modeProblem(file, fi, false); p != "" {
		probs = append(probs, p)
	}
	if di, err := os.Lstat(dir); err != nil {
		probs = append(probs, err.Error())
	} else if p := d.modeProblem(dir, di, true); p != "" {
		probs = append(probs, p)
	}
	if len(probs) > 0 {
		c.Status = StatusFail
		c.Detail = strings.Join(probs, "; ")
		c.Fix = fmt.Sprintf("chmod 700 %s && chmod 600 %s, owned by uid %d", dir, file, d.e.UID)
		return c
	}
	c.Detail = fmt.Sprintf("%s is 0600 in a 0700 directory, owned by uid %d", file, d.e.UID)
	return c
}

func owner(fi os.FileInfo) int {
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		return int(st.Uid)
	}
	return -1
}

func (d *doctor) modeProblem(p string, fi os.FileInfo, isDir bool) string {
	switch {
	case fi.Mode()&os.ModeSymlink != 0:
		return p + " is a symlink"
	case isDir && !fi.IsDir():
		return p + " is not a directory"
	case !isDir && !fi.Mode().IsRegular():
		return p + " is not a regular file"
	case owner(fi) != d.e.UID:
		return fmt.Sprintf("%s is owned by uid %d", p, owner(fi))
	case fi.Mode().Perm()&0o077 != 0:
		return fmt.Sprintf("%s has mode %04o", p, fi.Mode().Perm())
	}
	return ""
}

func (d *doctor) describeMode(p string, fi os.FileInfo) string {
	if prob := d.modeProblem(p, fi, true); prob != "" {
		return prob
	}
	return p + " is 0700"
}

// stateNote adds an unreadable setup.json to D5, since the state file
// records the service. It raises ok to warn and never lowers a fail.
func (d *doctor) stateNote(c Check) Check {
	if d.stErr == nil {
		return c
	}
	c.Detail += "; setup.json was not read: " + d.stErr.Error()
	if c.Status == StatusOK {
		c.Status = StatusWarn
	}
	if c.Fix == "" {
		c.Fix = "move " + d.e.statePath() + " aside and run gh-run-tap setup"
	}
	return c
}

// D5: the unit is present, equal to what setup renders, and loaded.
// Under setup --no-service there is no unit to check, so D5 warns.
func (d *doctor) service(ctx context.Context) Check {
	c := Check{ID: "D5", Name: "service"}
	if d.mgr == nil {
		_, err := newManager(d.e)
		c.Status, c.Detail = StatusFail, err.Error()
		return c
	}
	m := d.mgr
	have, err := os.ReadFile(m.path)
	if errors.Is(err, os.ErrNotExist) {
		if d.st.ServiceSkipped {
			c.Status, c.Detail = StatusWarn, "skipped (--no-service)"
			return c
		}
		c.Status, c.Detail, c.Fix = StatusFail, m.path+" is absent", "run gh-run-tap setup"
		return c
	}
	if err != nil {
		c.Status, c.Detail = StatusFail, err.Error()
		return c
	}
	st, err := m.status(ctx)
	if err != nil {
		c.Status, c.Detail = StatusFail, err.Error()
		return c
	}
	if !st.loaded {
		c.Status = StatusFail
		c.Detail = m.path + " is present but not loaded"
		c.Fix = "run gh-run-tap setup to load it"
		if st.enabled {
			// Enabled but not active: systemd keeps restarting it, or
			// gave up after a failure.
			c.Detail = fmt.Sprintf("%s is enabled but not active (restart loop?); state %s", UnitName, st.state)
			c.Fix = "read the log at " + d.e.logPath() + ", or journalctl --user -u " + UnitName
		}
		if st.lastExit != "" {
			c.Detail += "; last exit status " + st.lastExit
		}
		return c
	}
	c.Status = StatusOK
	c.Detail = fmt.Sprintf("%s loaded from %s", m.kind, m.path)
	if st.lastExit != "" {
		c.Detail += "; last exit status " + st.lastExit
	}
	if want, ok := d.rendered(); ok && !bytes.Equal(want, have) {
		c.Status = StatusWarn
		c.Detail += "; the file differs from what setup renders"
		c.Fix = "run gh-run-tap setup to replace it"
	}
	return c
}

// rendered is the unit setup would write now, from the recorded port,
// socket and allow-hosts and the binary setup would pick.
func (d *doctor) rendered() ([]byte, bool) {
	u := UnitSpec{Port: DefaultPort, LogFile: d.e.logPath(), AllowHosts: d.st.AllowHosts}
	if s := d.st.Service; s != nil {
		u.Binary, u.Socket = s.Binary, s.Socket
		if s.Port != 0 {
			u.Port = s.Port
		}
	}
	if bin, err := resolveBinary(d.e); err == nil {
		u.Binary = bin
	}
	u.GH = unitGH(d.e, d.st.Service != nil && d.st.Service.NoReconcile)
	if u.Binary == "" {
		return nil, false
	}
	b, err := d.mgr.render(u)
	return b, err == nil
}

// D6: the socket answers hello and status within ProbeTimeout.
func (d *doctor) daemon(ctx context.Context) (*hub.Status, Check) {
	c := Check{ID: "D6", Name: "daemon"}
	sock := d.socket()
	pctx, cancel := context.WithTimeout(ctx, ProbeTimeout)
	defer cancel()
	st, err := d.e.Probe(pctx, sock)
	if err != nil || st == nil {
		if err == nil {
			err = errors.New("empty status")
		}
		c.Status = StatusFail
		c.Detail = fmt.Sprintf("no answer on %s: %v", sock, err)
		c.Fix = "check D5 and the log at " + d.e.logPath()
		if d.st.ServiceSkipped {
			c.Fix = "setup ran with --no-service: start gh-run-tap serve yourself"
		}
		return nil, c
	}
	c.Status, c.Detail = StatusOK, "answered on "+sock
	return st, c
}

// D7: what the receiver has seen. It never fails; it warns when no ping
// has ever arrived.
func (d *doctor) receiver(st *hub.Status) Check {
	c := Check{ID: "D7", Name: "receiver"}
	if st == nil {
		c.Status, c.Detail = StatusWarn, "skipped: the daemon did not answer"
		return c
	}
	now := d.e.Now()
	parts := []string{"started " + st.StartedAt.UTC().Format(time.RFC3339)}
	if st.LastPingAt != nil {
		parts = append(parts, "last ping "+age(now, *st.LastPingAt)+" ago")
	} else {
		parts = append(parts, "no ping yet")
	}
	if st.LastDeliveryAt != nil {
		parts = append(parts, "last delivery "+age(now, *st.LastDeliveryAt)+" ago")
	} else {
		parts = append(parts, "no delivery yet")
	}
	keys := make([]string, 0, len(st.Rejections))
	for k, v := range st.Rejections {
		if v > 0 {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	if len(keys) == 0 {
		parts = append(parts, "no rejections")
	} else {
		r := make([]string, len(keys))
		for i, k := range keys {
			r[i] = fmt.Sprintf("%s %d", k, st.Rejections[k])
		}
		parts = append(parts, "rejections: "+strings.Join(r, ", "))
	}
	c.Detail = strings.Join(parts, "; ")
	c.Status = StatusOK
	if st.LastPingAt == nil {
		c.Status = StatusWarn
		c.Fix = "no webhook has reached the daemon; check the hook's URL and the tunnel"
	}
	return c
}

func age(now, t time.Time) string {
	d := now.Sub(t)
	if d < 0 {
		d = 0
	}
	return d.Truncate(time.Second).String()
}

// D12: the daemon's state file beside its socket, and what the daemon
// reports about its last load and save. A file the daemon would refuse to
// load fails; a refused load or a failed save warns.
func (d *doctor) stateFile(st *hub.Status) Check {
	c := Check{ID: "D12", Name: "state file", Status: StatusOK}
	p := filepath.Join(filepath.Dir(d.socket()), daemon.StateFile)
	var parts []string
	fi, err := os.Lstat(p)
	switch {
	case errors.Is(err, os.ErrNotExist):
		parts = append(parts, p+" is absent")
	case err != nil:
		c.Status, c.Detail = StatusFail, err.Error()
		return c
	case fi.Mode()&os.ModeSymlink != 0 || !fi.Mode().IsRegular():
		c.Status, c.Fix = StatusFail, "remove "+p+"; the daemon writes a new one at its next save"
		c.Detail = p + " is not a regular file"
		return c
	case owner(fi) != d.e.UID:
		c.Status, c.Fix = StatusFail, "remove "+p+"; the daemon writes a new one at its next save"
		c.Detail = fmt.Sprintf("%s is owned by uid %d, not %d", p, owner(fi), d.e.UID)
		return c
	case fi.Mode()&(os.ModePerm|os.ModeSetuid|os.ModeSetgid|os.ModeSticky) != 0o600:
		c.Status, c.Fix = StatusFail, "chmod 600 "+p
		c.Detail = fmt.Sprintf("%s has mode %04o, want 0600; the daemon will not load it", p, fi.Mode().Perm())
		return c
	default:
		parts = append(parts, p+" is 0600")
	}
	var ps *hub.PersistStatus
	if st != nil {
		ps = st.Persist
	}
	switch {
	case st == nil:
		c.Status = StatusWarn
		parts = append(parts, "the daemon did not answer, so its last load and save are unknown")
	case ps == nil:
		c.Status, c.Fix = StatusWarn, "restart the daemon"
		parts = append(parts, "the daemon reports no state file; it started before this version")
	case ps.Loaded == hub.LoadedOff:
		c.Status, c.Fix = StatusWarn, "restart the daemon with gh-run-tap serve"
		parts = append(parts, "the daemon runs without a state file, so a restart empties its dedupe set and run cache")
	default:
		switch ps.Loaded {
		case hub.LoadedOK:
			parts = append(parts, fmt.Sprintf("loaded %d runs and %d delivery ids at start, dropped %d", ps.RestoredRuns, ps.RestoredDedupe, ps.Dropped))
		case hub.LoadedAbsent:
			parts = append(parts, "no file to load at start")
		case hub.LoadedBad:
			c.Status = StatusWarn
			// The daemon fixes loaded at start, so only a restart clears this.
			c.Fix = "read the log at " + d.e.logPath() + " for the reason; restart the daemon to clear this warning, and remove " + p + ".bad if you no longer need it"
			parts = append(parts, "the last load found an unusable file, moved it to "+p+".bad and started empty")
		}
		if ps.LastSaveAt != nil {
			parts = append(parts, "last saved "+age(d.e.Now(), *ps.LastSaveAt)+" ago")
		}
		if ps.LastSaveFailed {
			c.Status = StatusWarn
			c.Fix = "read the log at " + d.e.logPath() + "; check free space and the mode of " + filepath.Dir(p)
			parts = append(parts, fmt.Sprintf("the last save failed (%d failed saves since start); the daemon keeps state in memory and retries every 60s", ps.SaveErrors))
		}
	}
	c.Detail = strings.Join(parts, "; ")
	return c
}
