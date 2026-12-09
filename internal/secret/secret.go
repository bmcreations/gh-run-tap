// Package secret loads the webhook secret (spec section 4.3).
package secret

import (
	"bytes"
	"errors"
	"fmt"
	"os/exec"
	"runtime"
	"unicode/utf8"
)

// MinLen is the shortest secret the daemon accepts, in characters.
const MinLen = 32

// EnvVar names the environment variable that overrides the Keychain.
const EnvVar = "GH_RUN_TAP_SECRET"

// Keychain item that holds the secret.
const (
	KeychainService = "gh-run-tap"
	KeychainAccount = "webhook-secret"
)

// ErrNotFound means neither source holds a secret.
var ErrNotFound = errors.New("no webhook secret: set " + EnvVar +
	" or add a Keychain item with service " + KeychainService + " and account " + KeychainAccount)

// ErrTooShort means the secret is under MinLen characters. Its message
// never includes the secret.
var ErrTooShort = fmt.Errorf("webhook secret is shorter than %d characters", MinLen)

// Lookup returns the secret from one source, or ErrNotFound.
type Lookup func() (string, error)

// Load returns the secret from getenv(EnvVar) or, when that is empty, from
// keychain, and refuses one under MinLen characters.
func Load(getenv func(string) string, keychain Lookup) (string, error) {
	s := getenv(EnvVar)
	if s == "" {
		var err error
		if s, err = keychain(); err != nil {
			return "", err
		}
	}
	if err := Check(s); err != nil {
		return "", err
	}
	return s, nil
}

// Check refuses an empty or short secret.
func Check(s string) error {
	if s == "" {
		return ErrNotFound
	}
	if utf8.RuneCountInString(s) < MinLen {
		return ErrTooShort
	}
	return nil
}

// Keychain reads the secret from the macOS login Keychain with
// /usr/bin/security. Its output is never logged.
func Keychain() (string, error) {
	if runtime.GOOS != "darwin" {
		return "", ErrNotFound
	}
	out, err := exec.Command("/usr/bin/security", "find-generic-password",
		"-s", KeychainService, "-a", KeychainAccount, "-w").Output()
	if err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) && ee.ExitCode() == 44 {
			return "", ErrNotFound
		}
		return "", fmt.Errorf("reading the Keychain item failed: %v", err)
	}
	return string(bytes.TrimRight(out, "\n")), nil
}
