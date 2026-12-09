package main

import (
	"fmt"
	"io"
	"runtime/debug"
	"strings"
)

// Set at build time by GoReleaser:
//
//	-X main.version={{.Version}} -X main.commit={{.ShortCommit}} -X main.date={{.Date}}
//
// A build without them (go build, go install) reports version "dev" and
// takes the commit and date from the Go toolchain's VCS stamp when it has one.
var (
	version = "dev"
	commit  = ""
	date    = ""
)

// readBuildInfo is debug.ReadBuildInfo. Tests replace it so they do not
// depend on how the test binary was built.
var readBuildInfo = debug.ReadBuildInfo

type build struct {
	version, commit, date string
}

// resolveBuild fills an unstamped commit or date from the VCS settings in
// the build info. The version is never taken from there: an unstamped build
// is "dev", whatever module version go install recorded.
func resolveBuild(version, commit, date string, read func() (*debug.BuildInfo, bool)) build {
	b := build{version: version, commit: commit, date: date}
	if b.commit != "" && b.date != "" {
		return b
	}
	info, ok := read()
	if !ok || info == nil {
		return b
	}
	var rev, at string
	dirty := false
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			rev = s.Value
		case "vcs.time":
			at = s.Value
		case "vcs.modified":
			dirty = s.Value == "true"
		}
	}
	if b.commit == "" && rev != "" {
		if len(rev) > 7 {
			rev = rev[:7]
		}
		if dirty {
			rev += "-dirty"
		}
		b.commit = rev
	}
	if b.date == "" {
		b.date = at
	}
	return b
}

// String is the one line `gh-run-tap version` prints, such as
// "gh-run-tap 0.1.0 (commit 5f7ea47, built 2026-12-09T12:00:00Z)".
func (b build) String() string {
	var extra []string
	if b.commit != "" {
		extra = append(extra, "commit "+b.commit)
	}
	if b.date != "" {
		extra = append(extra, "built "+b.date)
	}
	s := "gh-run-tap " + b.version
	if len(extra) > 0 {
		s += " (" + strings.Join(extra, ", ") + ")"
	}
	return s
}

func printVersion(args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 {
		fmt.Fprintf(stderr, "gh-run-tap: version takes no arguments\n%s", usage)
		return 2
	}
	fmt.Fprintln(stdout, resolveBuild(version, commit, date, readBuildInfo))
	return 0
}
