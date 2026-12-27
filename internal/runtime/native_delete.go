package runtime

import (
	"context"
	"errors"
	"log"
	"os"
	"path/filepath"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (m *Manager) deleteVisible(ctx context.Context, req capri.ArchiveChange) (capri.NativeSessionHit, error) {
	var empty capri.NativeSessionHit
	if sa, err := m.storeArchive(req.RuntimeID, capri.NativeDirectDelete); err == nil {
		owner, err := m.owner(req.SessionID, true)
		if err != nil {
			return empty, err
		}
		if owner.driver.Info().ID != req.RuntimeID {
			return empty, protocol.ErrNotFound
		}
		updated, err := sa.ChangeArchive(ctx, protocol.HistorySource{ID: req.SessionID, NativeID: req.SessionID, Cwd: req.Cwd}, req.Action)
		if err != nil {
			return empty, err
		}
		m.bus.Publish(capri.Event{"type": "sessions_changed"})
		return nativeHit(req.RuntimeID, updated), nil
	}
	driver, source, release, err := m.historyOwner(ctx, req.SessionID, req.RuntimeID, req.Cwd, true)
	if err != nil {
		return empty, err
	}
	defer release()
	deleter, ok := driver.(protocol.NativeDeleter)
	if !ok || !m.runtimeInfo(driver).Capabilities[capri.NativeDirectDelete] {
		return empty, protocol.ErrUnsupported
	}
	current, found := m.lookup(source.ID)
	if !found || source.NativeID == "" {
		return empty, protocol.ErrNotFound
	}
	current.mu.Lock()
	record := current.record
	busy := current.hasLiveResources()
	current.mu.Unlock()
	if busy {
		return empty, protocol.ErrBusy
	}
	current.stop()
	err = m.removeNativeFiles(func() error {
		err := deleter.DeleteNative(ctx, source)
		// A draft may never have materialized a native transcript.
		if !record.Persisted && errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}, current.path(".json"), current.path(".jsonl"))
	if err != nil {
		return empty, err
	}
	current.mu.Lock()
	current.closed = true
	current.mu.Unlock()
	m.mu.Lock()
	delete(m.sessions, source.ID)
	m.mu.Unlock()
	current.changed()
	return nativeHit(req.RuntimeID, protocol.DiscoveredSession{HistorySource: source, Title: record.Title, Updated: record.Updated}), nil
}

// Park the index and legacy transcript before committing the native deletion.
// A rejected operation must leave both files available for the next restore.
func (m *Manager) removeNativeFiles(remove func() error, paths ...string) (err error) {
	dir, err := os.MkdirTemp(m.dir, ".delete-")
	if os.IsNotExist(err) {
		return remove()
	}
	if err != nil {
		return err
	}
	var moved []string
	defer func() {
		if err == nil {
			// The native file is gone. Never recreate an index for it.
			if e := os.RemoveAll(dir); e != nil {
				log.Printf("清理会话索引暂存目录失败 %v", e)
			}
			return
		}
		for _, path := range moved {
			err = errors.Join(err, os.Rename(filepath.Join(dir, filepath.Base(path)), path))
		}
		err = errors.Join(err, os.Remove(dir))
	}()
	for _, path := range paths {
		info, e := os.Lstat(path)
		if os.IsNotExist(e) {
			continue
		}
		if e != nil {
			return e
		}
		if !info.Mode().IsRegular() {
			return protocol.ErrConflict
		}
		parked := filepath.Join(dir, filepath.Base(path))
		if e := os.Rename(path, parked); e != nil {
			return e
		}
		moved = append(moved, path)
	}
	return remove()
}
