//go:build !windows

package stdio

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

func systemLookup(ctx context.Context, name string) (string, string) {
	shell := os.Getenv("SHELL")
	if !filepath.IsAbs(shell) {
		shell = "/bin/bash"
		if runtime.GOOS == "darwin" {
			shell = "/bin/zsh"
		}
		if _, err := os.Stat(shell); err != nil {
			shell = "/bin/sh"
		}
	}
	// Start on a fresh line even if a shell startup banner has no newline.
	script := `printf '\nCAPRI_PATH=%s\n' "$PATH"`
	if name != "" {
		script += `
printf 'CAPRI_BIN='
which "$CAPRI_LOOKUP" || true`
	}
	cmd := exec.CommandContext(ctx, shell, "-ilc", script)
	cmd.Dir, _ = os.UserHomeDir()
	cmd.Env = append(cmd.Environ(), "CAPRI_LOOKUP="+name)
	cmd.WaitDelay = 200 * time.Millisecond
	output, err := cmd.Output()
	if err != nil {
		return "", ""
	}
	var path, bin string
	for line := range strings.SplitSeq(string(output), "\n") {
		if value, ok := strings.CutPrefix(line, "CAPRI_PATH="); ok {
			path = value
		}
		if value, ok := strings.CutPrefix(line, "CAPRI_BIN="); ok {
			bin = executablePath(value)
		}
	}
	return path, bin
}
