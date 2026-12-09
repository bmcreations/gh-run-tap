// Package secret loads and stores the webhook secret (spec section 4.3,
// slice 3 spec section 4.3).
package secret

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// MinLen is the shortest secret the daemon accepts, in characters.
const MinLen = 32

// EnvVar names the environment variable that overrides the stored secret.
const EnvVar = "GH_RUN_TAP_SECRET"

// Keychain item that holds the secret.
const (
	KeychainService = "gh-run-tap"
	KeychainAccount = "webhook-secret"
)

// ErrNotFound means no source holds a secret.
var ErrNotFound = errors.New("no webhook secret: set " + EnvVar +
	", add a Keychain item with service " + KeychainService + " and account " + KeychainAccount +
	", or write it to ~/.gh-run-tap/secret with mode 0600")

// ErrTooShort means the secret is under MinLen characters. Its message
// never includes the secret.
var ErrTooShort = fmt.Errorf("webhook secret is shorter than %d characters", MinLen)

// ErrExists means a store already holds a secret. Writers never replace
// one (slice 3 spec section 1, non-goals).
var ErrExists = errors.New("a webhook secret is already stored")

// Lookup returns the secret from one source, or ErrNotFound.
type Lookup func() (string, error)

// Load returns the secret from the first source that holds one, in the
// order of slice 3 spec section 4.3: getenv(EnvVar), then keychain, then
// file. It refuses one under MinLen characters.
//
// A keychain error other than ErrNotFound falls through to the file, and
// is returned only when the file is absent too. A file that exists but is
// refused (a symlink, another owner, loose modes) returns the file's
// error, which names the path. A nil Lookup counts as not found.
func Load(getenv func(string) string, keychain, file Lookup) (string, error) {
	s := getenv(EnvVar)
	if s == "" {
		var err error
		if s, err = lookup(keychain); err != nil {
			kerr := err
			if s, err = lookup(file); err != nil {
				if errors.Is(err, ErrNotFound) && !errors.Is(kerr, ErrNotFound) {
					return "", kerr
				}
				return "", err
			}
		}
	}
	if err := Check(s); err != nil {
		return "", err
	}
	return s, nil
}

func lookup(l Lookup) (string, error) {
	if l == nil {
		return "", ErrNotFound
	}
	s, err := l()
	if err == nil && s == "" {
		err = ErrNotFound
	}
	return s, err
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

// checkStorable refuses a value a store cannot hold as one line.
func checkStorable(s string) error {
	if err := Check(s); err != nil {
		return err
	}
	if strings.ContainsAny(s, "\r\n\x00") {
		return errors.New("webhook secret holds a line break or NUL")
	}
	return nil
}
