package pi

import (
	"context"
	"os"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// SessionsDir governs discovery. Pi can also create records in its own
// agent directory, even when discovery is disabled or points elsewhere.
func (driver Driver) sessionRoots() []string {
	home := stdio.EnvValue(driver.Env, "HOME")
	if home == "" {
		home, _ = os.UserHomeDir()
	}
	resolve := func(key string) string {
		path := stdio.EnvValue(driver.Env, key)
		if rel, ok := strings.CutPrefix(path, "~/"); ok {
			return filepath.Join(home, rel)
		}
		return path
	}
	agent := resolve("PI_CODING_AGENT_DIR")
	if agent == "" {
		agent = filepath.Join(home, ".pi", "agent")
	}
	return []string{driver.SessionsDir, resolve("PI_CODING_AGENT_SESSION_DIR"), filepath.Join(agent, "sessions")}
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
