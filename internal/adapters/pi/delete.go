package pi

import (
	"context"
	"os"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func (driver Driver) configPath(key, fallback string) string {
	home := stdio.EnvValue(driver.Env, "HOME")
	if home == "" {
		home, _ = os.UserHomeDir()
	}
	path := stdio.EnvValue(driver.Env, key)
	if path == "" {
		path = fallback
	}
	if rel, ok := strings.CutPrefix(path, "~/"); ok {
		return filepath.Join(home, rel)
	}
	return path
}

func (driver Driver) agentDir() string {
	return driver.configPath("PI_CODING_AGENT_DIR", "~/.pi/agent")
}

// Pi can create records in its own agent directory even with discovery disabled.
func (driver Driver) sessionRoots() []string {
	return []string{driver.SessionsDir, driver.configPath("PI_CODING_AGENT_SESSION_DIR", ""), filepath.Join(driver.agentDir(), "sessions")}
}

func (driver Driver) DeleteNative(ctx context.Context, source protocol.HistorySource) error {
	if source.File == "" {
		return os.ErrNotExist
	}
	if !filepath.IsAbs(source.File) || filepath.Ext(source.File) != ".jsonl" || source.NativeID == "" {
		return protocol.ErrInvalid
	}
	for _, dir := range driver.sessionRoots() {
		if !filepath.IsAbs(dir) {
			continue
		}
		name, err := filepath.Rel(dir, source.File)
		if err != nil || !filepath.IsLocal(name) {
			continue
		}
		root, err := os.OpenRoot(dir)
		if err != nil {
			return err
		}
		defer root.Close()
		info, err := root.Lstat(name)
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return protocol.ErrConflict
		}
		file, err := root.Open(name)
		if err != nil {
			return err
		}
		defer file.Close()
		row, _, err := readHeader(file, source)
		if err != nil {
			return err
		}
		now, err := root.Lstat(name)
		if err != nil || !os.SameFile(info, now) || info.Size() != now.Size() || !info.ModTime().Equal(now.ModTime()) || row.ID != source.ID {
			return protocol.ErrConflict
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		return root.Remove(name)
	}
	return protocol.ErrUnsupported
}
