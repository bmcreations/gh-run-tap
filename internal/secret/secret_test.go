package secret_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/bmcreations/gh-run-tap/internal/secret"
)

func env(v string) func(string) string {
	return func(k string) string {
		if k == secret.EnvVar {
			return v
		}
		return ""
	}
}

func keychain(v string, err error) secret.Lookup {
	return func() (string, error) { return v, err }
}

func TestLoad(t *testing.T) {
	good := strings.Repeat("e", 32)
	other := strings.Repeat("k", 40)
	cases := []struct {
		name    string
		env     string
		kc      secret.Lookup
		want    string
		wantErr error
	}{
		{"env wins", good, keychain(other, nil), good, nil},
		{"keychain when env empty", "", keychain(other, nil), other, nil},
		{"neither", "", keychain("", secret.ErrNotFound), "", secret.ErrNotFound},
		{"short env", strings.Repeat("e", 31), keychain(other, nil), "", secret.ErrTooShort},
		{"short keychain", "", keychain(strings.Repeat("k", 31), nil), "", secret.ErrTooShort},
		{"32 runes counted, not bytes", strings.Repeat("é", 31), nil, "", secret.ErrTooShort},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := secret.Load(env(c.env), c.kc)
			if !errors.Is(err, c.wantErr) || got != c.want {
				t.Fatalf("Load = %q, %v; want %q, %v", got, err, c.want, c.wantErr)
			}
			if err != nil && c.env != "" && strings.Contains(err.Error(), c.env) {
				t.Error("error repeats the secret")
			}
		})
	}
}
