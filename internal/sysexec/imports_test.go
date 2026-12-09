package sysexec_test

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// B1: only sysexec runs programs. The packages that run security, gh,
// launchctl or systemctl take a sysexec.Runner and never import os/exec,
// so a test can record every call. setup, doctor and uninstall join the
// list as they land.
func TestOnlySysexecImportsOSExec(t *testing.T) {
	checked := 0
	for _, pkg := range []string{"secret", "setup", "doctor", "uninstall"} {
		dir := filepath.Join("..", pkg)
		if _, err := os.Stat(dir); os.IsNotExist(err) {
			continue
		}
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range files {
			if strings.HasSuffix(file, "_test.go") {
				continue
			}
			f, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.ImportsOnly)
			if err != nil {
				t.Fatal(err)
			}
			checked++
			for _, imp := range f.Imports {
				if p, _ := strconv.Unquote(imp.Path.Value); p == "os/exec" {
					t.Errorf("%s imports os/exec; run programs through sysexec.Runner", file)
				}
			}
		}
	}
	if checked == 0 {
		t.Fatal("no files checked")
	}
}
