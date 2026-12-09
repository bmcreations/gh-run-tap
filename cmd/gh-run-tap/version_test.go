package main

import (
	"bytes"
	"runtime/debug"
	"testing"
)

func vcsInfo(rev, at, modified string) func() (*debug.BuildInfo, bool) {
	return func() (*debug.BuildInfo, bool) {
		info := &debug.BuildInfo{Main: debug.Module{Path: "github.com/bmcreations/gh-run-tap", Version: "v9.9.9"}}
		for k, v := range map[string]string{"vcs.revision": rev, "vcs.time": at, "vcs.modified": modified} {
			if v != "" {
				info.Settings = append(info.Settings, debug.BuildSetting{Key: k, Value: v})
			}
		}
		return info, true
	}
}

func noInfo() (*debug.BuildInfo, bool) { return nil, false }

func TestResolveBuild(t *testing.T) {
	const rev = "5f7ea47c0ffee0000000000000000000deadbeef"
	for _, c := range []struct {
		name                  string
		version, commit, date string
		read                  func() (*debug.BuildInfo, bool)
		want                  string
	}{
		{
			name: "stamped by goreleaser", version: "0.1.0", commit: rev, date: "2026-12-09T12:00:00Z",
			read: func() (*debug.BuildInfo, bool) { t.Error("build info read for a stamped build"); return nil, false },
			want: "gh-run-tap 0.1.0 (commit " + rev + ", built 2026-12-09T12:00:00Z)",
		},
		{
			name: "go build in a clean checkout", version: "dev",
			read: vcsInfo(rev, "2026-12-08T10:00:00Z", "false"),
			want: "gh-run-tap dev (commit 5f7ea47c0ffe, built 2026-12-08T10:00:00Z)",
		},
		{
			name: "go build with local edits", version: "dev",
			read: vcsInfo(rev, "2026-12-08T10:00:00Z", "true"),
			want: "gh-run-tap dev (commit 5f7ea47c0ffe-dirty, built 2026-12-08T10:00:00Z)",
		},
		{
			// go install ...@latest records a module version but no VCS
			// settings. The version stays dev (spec slice 3, section 6.1).
			name: "go install from the module proxy", version: "dev",
			read: vcsInfo("", "", ""),
			want: "gh-run-tap dev",
		},
		{
			name: "no build info", version: "dev", read: noInfo,
			want: "gh-run-tap dev",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := resolveBuild(c.version, c.commit, c.date, c.read).String(); got != c.want {
				t.Errorf("got  %q\nwant %q", got, c.want)
			}
		})
	}
}

func TestVersionCommand(t *testing.T) {
	saved := [...]string{version, commit, date}
	savedRead := readBuildInfo
	t.Cleanup(func() {
		version, commit, date = saved[0], saved[1], saved[2]
		readBuildInfo = savedRead
	})
	version, commit, date = "1.2.3", "abc1234", "2026-12-09T00:00:00Z"
	readBuildInfo = noInfo

	var stdout, stderr bytes.Buffer
	if code := run([]string{"version"}, func(string) string { return "" }, &stdout, &stderr); code != 0 {
		t.Fatalf("exit = %d, stderr = %q", code, stderr.String())
	}
	// The Homebrew formula's test asserts the bare version appears.
	if want := "gh-run-tap 1.2.3 (commit abc1234, built 2026-12-09T00:00:00Z)\n"; stdout.String() != want {
		t.Errorf("stdout = %q, want %q", stdout.String(), want)
	}
	if stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"version", "extra"}, func(string) string { return "" }, &stdout, &stderr); code != 2 {
		t.Errorf("version with an argument: exit = %d, want 2", code)
	}
	if stdout.Len() != 0 {
		t.Errorf("version with an argument wrote stdout %q", stdout.String())
	}
}
