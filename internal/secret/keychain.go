package secret

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/bmcreations/gh-run-tap/internal/sysexec"
)

// SecurityPath is the macOS Keychain tool.
const SecurityPath = "/usr/bin/security"

// CommandTimeout bounds each security run (slice 3 spec section 10), so a
// Keychain prompt nobody answers fails instead of hanging the daemon.
const CommandTimeout = 10 * time.Second

// exitNotFound is errSecItemNotFound as security's exit status.
const exitNotFound = 44

// keychainValue is what Write puts on the security -i command line: no
// whitespace, quote or backslash that its parser would read.
// MaxKeychainLen caps the value Write passes to security -i.
const MaxKeychainLen = 256

var keychainValue = regexp.MustCompile(`^[A-Za-z0-9._~+/=-]+$`)

// ErrUnverified means security reported success but reading the item back
// did not return the value written (slice 3 spec item M1).
var ErrUnverified = errors.New("the Keychain item could not be read back after writing it")

// Keychain reads and writes the login Keychain item through security.
// Every run goes through Runner, so tests script security instead of
// touching a Keychain. Off darwin, Lookup reports ErrNotFound and Write
// refuses.
type Keychain struct {
	Runner  sysexec.Runner
	GOOS    string
	Timeout time.Duration // 0 means CommandTimeout
}

func (k Keychain) run(args []string, stdin []byte) (sysexec.Result, error) {
	timeout := k.Timeout
	if timeout <= 0 {
		timeout = CommandTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	res, err := k.Runner.Run(ctx, sysexec.Cmd{Path: SecurityPath, Args: args, Stdin: stdin})
	if errors.Is(err, context.DeadlineExceeded) {
		return res, fmt.Errorf("security did not finish within %v", timeout)
	}
	return res, err
}

// Lookup returns the item's value. Its output is never logged, and its
// errors never carry security's output.
func (k Keychain) Lookup() (string, error) {
	if k.GOOS != "darwin" {
		return "", ErrNotFound
	}
	res, err := k.run([]string{"find-generic-password",
		"-s", KeychainService, "-a", KeychainAccount, "-w"}, nil)
	switch {
	case err != nil:
		return "", fmt.Errorf("reading the Keychain item failed: %v", err)
	case res.ExitCode == exitNotFound:
		return "", ErrNotFound
	case res.ExitCode != 0:
		return "", fmt.Errorf("reading the Keychain item failed: security exited with status %d", res.ExitCode)
	}
	return string(bytes.TrimRight(res.Stdout, "\n")), nil
}

// Exists reports whether the item exists, without reading its value.
func (k Keychain) Exists() (bool, error) {
	if k.GOOS != "darwin" {
		return false, nil
	}
	res, err := k.run([]string{"find-generic-password",
		"-s", KeychainService, "-a", KeychainAccount}, nil)
	switch {
	case err != nil:
		return false, fmt.Errorf("querying the Keychain item failed: %v", err)
	case res.ExitCode == 0:
		return true, nil
	case res.ExitCode == exitNotFound:
		return false, nil
	}
	return false, fmt.Errorf("querying the Keychain item failed: security exited with status %d", res.ExitCode)
}

// Write creates the item with value and reads it back. The value goes on
// the stdin of security -i, never in an argv (slice 3 spec section 4.3).
// It returns ErrExists when the item exists, and never passes -U, so an
// existing item is never overwritten. Errors never carry the value or
// security's output.
func (k Keychain) Write(value string) error {
	if k.GOOS != "darwin" {
		return errors.New("the Keychain store is macOS only")
	}
	if err := checkStorable(value); err != nil {
		return err
	}
	if !keychainValue.MatchString(value) {
		return errors.New("webhook secret holds a character the Keychain writer does not pass to security")
	}
	if len(value) > MaxKeychainLen {
		return fmt.Errorf("webhook secret is longer than %d characters, which the Keychain writer does not pass to security", MaxKeychainLen)
	}
	if value[0] == '-' {
		return errors.New("webhook secret starts with -, which security would read as an option")
	}
	exists, err := k.Exists()
	if err != nil {
		return err
	}
	if exists {
		return ErrExists
	}
	cmd := "add-generic-password -s " + KeychainService + " -a " + KeychainAccount + " -w " + value + "\n"
	res, err := k.run([]string{"-i"}, []byte(cmd))
	switch {
	case err != nil:
		return fmt.Errorf("writing the Keychain item failed: %v", err)
	case res.ExitCode != 0:
		return fmt.Errorf("writing the Keychain item failed: security exited with status %d", res.ExitCode)
	}
	got, err := k.Lookup()
	if err != nil || got != value {
		return ErrUnverified
	}
	return nil
}

// Delete removes the item. It reports ErrNotFound when there is none.
// Callers delete only an item that setup created, or one the person
// confirmed (slice 3 spec sections 4.3 and 5.2).
func (k Keychain) Delete() error {
	if k.GOOS != "darwin" {
		return ErrNotFound
	}
	res, err := k.run([]string{"delete-generic-password",
		"-s", KeychainService, "-a", KeychainAccount}, nil)
	switch {
	case err != nil:
		return fmt.Errorf("deleting the Keychain item failed: %v", err)
	case res.ExitCode == exitNotFound:
		return ErrNotFound
	case res.ExitCode != 0:
		return fmt.Errorf("deleting the Keychain item failed: security exited with status %d", res.ExitCode)
	}
	return nil
}
