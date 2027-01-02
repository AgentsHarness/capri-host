package rpc

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

var _ protocol.SessionArchive = (*Driver)(nil)

func publicSessionID(kind, nativeID string) string {
	hash := sha256.Sum256([]byte(nativeID))
	return kind + "_" + hex.EncodeToString(hash[:16])
}

func (driver *Driver) ArchiveID(nativeID string) string {
	return publicSessionID(driver.Kind, nativeID)
}

func (driver *Driver) CloseArchive() { driver.archiveClosed.Store(true) }

func (driver *Driver) env(key string) string {
	return stdio.EnvValue(driver.Env, key)
}

// Match the child process environment, including explicit per-agent overrides.
func (driver *Driver) archiveHome() (string, error) {
	if driver.archiveClosed.Load() {
		return "", context.Canceled
	}
	if driver.Kind != "codex" && driver.Kind != "dsh" {
		return "", protocol.ErrUnsupported
	}
	dir := driver.env(strings.ToUpper(driver.Kind) + "_HOME")
	if filepath.IsAbs(dir) {
		if real, err := filepath.EvalSymlinks(dir); err == nil {
			return real, nil
		}
		return filepath.Clean(dir), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	if dir != "" {
		return filepath.Join(home, dir), nil
	}
	if override := driver.env("HOME"); filepath.IsAbs(override) && runtime.GOOS != "windows" {
		home = override
	}
	return filepath.Join(home, "."+driver.Kind), nil
}

func number(value any) int64 {
	n, _ := value.(float64)
	return int64(n)
}

func codexRoot(thread object) bool {
	source := stdio.Map(thread["source"])
	return thread["parentThreadId"] == nil && thread["ephemeral"] != true && source["subagent"] == nil && source["subAgent"] == nil && source["internal"] == nil
}

func (driver *Driver) discovered(id, cwd, name, preview string, created, updated int64) protocol.DiscoveredSession {
	title := strings.TrimSpace(name)
	if title == "" {
		title = protocol.PromptPreview(strings.Join(strings.Fields(preview), " "), 120)
	}
	return protocol.DiscoveredSession{
		HistorySource: protocol.HistorySource{ID: driver.ArchiveID(id), NativeID: id, Cwd: protocol.NormalizePath(cwd)},
		Title:         title, Created: created, Updated: max(created, updated),
	}
}

func (driver *Driver) ArchiveSessions(ctx context.Context) ([]protocol.DiscoveredSession, error) {
	if driver.Kind == "agy" {
		return driver.agySessions(ctx)
	}
	home, err := driver.archiveHome()
	if err != nil {
		return nil, err
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if driver.Kind == "codex" {
		return driver.codexSessions(ctx, home)
	}
	return driver.dshCatalogSessions(ctx, home, "", false)
}

func (driver *Driver) Replay(ctx context.Context, source protocol.HistorySource) ([]object, error) {
	if source.ID == "" || source.NativeID == "" || !filepath.IsAbs(source.Cwd) {
		return nil, protocol.ErrInvalid
	}
	if driver.Kind == "agy" {
		return driver.replayAGY(ctx, source)
	}
	home, err := driver.archiveHome()
	if err != nil {
		return nil, err
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	replay := archiveReplay{source: source}
	if driver.Kind == "codex" {
		err = driver.replayCodex(ctx, home, &replay)
	} else {
		err = driver.replayDSH(ctx, home, &replay)
	}
	if err != nil {
		return nil, err
	}
	return replay.rows, ctx.Err()
}
