package runtime

import (
	"cmp"
	"context"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func (current *session) refreshNativeSize() {
	if current.record.File != "" {
		if info, err := os.Stat(current.record.File); err == nil && info.Size() > 0 {
			current.record.Persisted = true
			current.record.StatsBytes = info.Size()
		}
	}
}

func (manager *Manager) controlSession(id string) (*session, error) {
	current, managed := manager.lookup(id)
	if !managed {
		return nil, unsupported
	}
	if current == nil {
		return nil, missing
	}
	return current, nil
}

func (manager *Manager) BranchSession(ctx context.Context, id, action, entryID string) (map[string]any, error) {
	switch action {
	case "list", "tree", "clone":
	case "fork":
		if strings.TrimSpace(entryID) == "" {
			return nil, protocol.ErrInvalid
		}
	default:
		return nil, protocol.ErrInvalid
	}
	current, err := manager.controlSession(id)
	if err != nil {
		return nil, err
	}
	current.op.Lock()
	defer current.op.Unlock()
	current.mu.Lock()
	record, closed := current.record, current.closed
	title := cmp.Or(record.Title, current.preview)
	busy := current.active != nil || len(current.pending) > 0 || !current.compactAt.IsZero()
	current.mu.Unlock()
	if closed {
		return nil, missing
	}
	driver := manager.drivers[record.Runtime]
	brancher, ok := driver.(protocol.Brancher)
	if !ok || !driver.Info().Available {
		return nil, unsupported
	}
	if busy && (action == "clone" || action == "fork") {
		return nil, protocol.ErrBusy
	}
	deadline, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	result, err := brancher.Branch(deadline, record.source(0), action, entryID)
	if err != nil {
		return nil, err
	}
	if action == "list" || action == "tree" {
		return result.Data, nil
	}
	child := result.Session
	if child == nil || !strings.HasPrefix(child.ID, record.Runtime+"_") || filepath.Base(child.ID) != child.ID ||
		child.NativeID == "" || child.NativeID == record.NativeID || child.Cwd != record.Cwd ||
		child.File == record.File || !filepath.IsAbs(child.File) || child.Limit <= 0 {
		return nil, protocol.ErrConflict
	}
	if child.Title == "" {
		child.Title = title
	}
	now := time.Now().UnixMilli()
	branch := manager.newSession(Record{ID: child.ID, NativeID: child.NativeID, File: child.File,
		Runtime: record.Runtime, Cwd: record.Cwd, Persisted: true, StatsBytes: child.Limit,
		Title: child.Title, Created: now, Updated: now})
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if manager.closed || manager.sessions[child.ID] != nil || manager.native != nil && manager.native.HasSession(child.ID) {
		return nil, protocol.ErrConflict
	}
	if err := branch.save(); err != nil {
		return nil, err
	}
	manager.sessions[child.ID] = branch
	branch.changed()
	if result.Data == nil {
		result.Data = make(map[string]any)
	}
	result.Data["sessionId"] = child.ID
	return result.Data, nil
}
