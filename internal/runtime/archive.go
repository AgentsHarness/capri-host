package runtime

import (
	"context"
	"errors"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// The sidebar requests the roster and workspace summaries together. Share
// their scan even if the first HTTP request is cancelled during navigation.
func (manager *Manager) refreshArchives(ctx context.Context) {
	if len(manager.registry.Load().archives) == 0 || ctx.Err() != nil {
		return
	}
	manager.archiveMu.Lock()
	manager.archiveAccess = time.Now()
	pending := manager.scanArchivesLocked(false)
	manager.archiveMu.Unlock()
	if pending != nil {
		select {
		case <-pending:
		case <-ctx.Done():
		}
	}
}

func (manager *Manager) discoverArchiveID(ctx context.Context, id string) {
	if len(manager.registry.Load().archives) == 0 || !manager.reserved(id) {
		return
	}
	if _, exists := manager.lookup(id); exists {
		return
	}
	if manager.registry.Load().archives[id[:strings.LastIndexByte(id, '_')]] != nil {
		manager.refreshArchives(ctx)
	}
}

func (manager *Manager) scanArchivesLocked(notify bool) chan struct{} {
	if manager.archiveScan != nil {
		return manager.archiveScan
	}
	if time.Since(manager.archiveChecked) < 300*time.Millisecond {
		return nil
	}
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if manager.closed {
		return nil
	}
	pending := make(chan struct{})
	manager.archiveScan = pending
	manager.driverTasks.Go(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()
		var wg sync.WaitGroup
		var changed atomic.Bool
		for kind, archive := range manager.registry.Load().archives {
			wg.Go(func() {
				manager.libraryMu.RLock()
				defer manager.libraryMu.RUnlock()
				started := time.Now().UnixMilli()
				sources, err := archive.ArchiveSessions(ctx)
				if err != nil {
					if !errors.Is(err, context.Canceled) {
						log.Printf("读取 %s 原生会话目录失败 %v", kind, err)
					}
					return
				}
				if ctx.Err() == nil && len(manager.mergeArchive(kind, archive, sources, started)) != 0 {
					changed.Store(true)
				}
			})
		}
		wg.Wait()
		manager.archiveMu.Lock()
		manager.archiveChecked = time.Now()
		manager.archiveScan = nil
		close(pending)
		manager.archiveMu.Unlock()
		if notify && changed.Load() {
			manager.bus.Publish(capri.Event{"type": "sessions_changed"})
		}
	})
	return pending
}

// Poll only after a catalog was requested. Foregrounding the web app starts
// a new observation window, so idle Hosts can stop scanning native storage.
func (manager *Manager) watchArchives(ctx context.Context) {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			manager.expireArchiveData(now)
			manager.archiveMu.Lock()
			if time.Since(manager.archiveAccess) < 2*time.Minute && time.Since(manager.archiveChecked) > 10*time.Second {
				manager.scanArchivesLocked(true)
			}
			manager.archiveMu.Unlock()
		}
	}
}

func (manager *Manager) watchArchiveChanges(ctx context.Context, kind string, archive protocol.ActiveArchive, changes <-chan string) {
	for {
		select {
		case <-ctx.Done():
			return
		case id, ok := <-changes:
			if !ok {
				return
			}
			if manager.registry.Load().archives[kind] == nil {
				continue
			}
			// Serialize with full snapshots and archive/restore. A scan taken
			// before a commit must not overwrite its newly published row.
			manager.libraryMu.Lock()
			readCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
			source, err := archive.ArchiveSession(readCtx, id)
			cancel()
			var changed []string
			if err == nil && source.NativeID == id {
				changed = manager.mergeArchive(kind, archive, []protocol.DiscoveredSession{source}, 0)
			}
			manager.libraryMu.Unlock()
			if len(changed) == 1 {
				// A browser may still be reading an evicted session. There was
				// no live peer to stream this turn to its open scrollback.
				manager.bus.Publish(capri.Event{"type": "sessions_changed", "params": map[string]any{"historySessionId": changed[0]}})
			}
		}
	}
}

// Merge by native identity. A zero start denotes a partial notification:
// only a complete snapshot can remove other entries from the catalog.
func (manager *Manager) mergeArchive(kind string, archive protocol.SessionArchive, sources []protocol.DiscoveredSession, started int64) []string {
	byNative := make(map[string]protocol.DiscoveredSession, len(sources))
	for _, source := range sources {
		if source.NativeID == "" || source.ID != archive.ArchiveID(source.NativeID) || !manager.reserved(source.ID) || !strings.HasPrefix(source.ID, kind+"_") || !filepath.IsAbs(source.Cwd) {
			continue
		}
		if old, ok := byNative[source.NativeID]; !ok || old.Updated < source.Updated {
			byNative[source.NativeID] = source
		}
	}
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if manager.closed || manager.registry.Load().archives[kind] == nil {
		return nil
	}
	var changed []string
	for id, current := range manager.sessions {
		current.mu.Lock()
		record := current.record
		if record.Runtime != kind || record.NativeID == "" {
			current.mu.Unlock()
			continue
		}
		source, exists := byNative[record.NativeID]
		if !exists && started == 0 {
			current.mu.Unlock()
			continue
		}
		delete(byNative, record.NativeID)
		if current.closed || current.active != nil || current.manual != nil || !current.compactAt.IsZero() || len(current.pending) > 0 || len(current.queue) > 0 || !current.op.TryLock() {
			current.mu.Unlock()
			continue
		}
		if !exists {
			// A branch may be registered between the native list and this merge.
			if record.NativeReplay && record.Persisted && record.Updated < started && current.peer == nil && !current.indexPending {
				current.closed = true
				delete(manager.sessions, id)
				_ = os.Remove(current.path(".json"))
				changed = append(changed, id)
			}
		} else if source.Title != "" && protocol.SameWorkspace(source.Cwd, record.Cwd) && current.mergeArchiveRecord(source) {
			changed = append(changed, id)
		}
		current.op.Unlock()
		current.mu.Unlock()
	}
	for _, source := range byNative {
		if source.Title == "" || manager.sessions[source.ID] != nil || manager.storeClaims(source.ID) {
			continue
		}
		if _, err := os.Lstat(filepath.Join(manager.dir, source.ID+".hidden")); !errors.Is(err, os.ErrNotExist) {
			continue
		}
		record, err := manager.restoreRecord(kind, source)
		if err != nil {
			continue
		}
		current := manager.newSession(record)
		current.archiveUpdated = source.Updated
		manager.sessions[record.ID] = current
		changed = append(changed, record.ID)
	}
	return changed
}

// Caller holds op and mu.
func (current *session) mergeArchiveRecord(source protocol.DiscoveredSession) bool {
	record := &current.record
	if record.WorkspaceRoots == nil && source.Roots != nil && current.peer == nil {
		record.WorkspaceRoots = source.Roots
	}
	if record.LocalTitle || (record.Title != "" && source.Updated < record.Updated) {
		source.Title = record.Title
	}
	previous := current.archiveUpdated
	current.archiveUpdated = source.Updated
	newer := source.Updated > record.Updated
	changed := record.Title != source.Title || newer || !record.Persisted
	if changed || previous != source.Updated {
		current.archiveRevision++
		current.archiveData = nil
		if newer && current.peer != nil {
			// An exclusive writer sees its own background commits. Reopening
			// it would discard session-scoped services such as dynamic plugins.
			writer, ok := current.peer.(protocol.ArchiveWriterPeer)
			current.archiveStale = !ok || !writer.HoldsArchiveWriter()
		}
	}
	record.Persisted = true
	record.Title = source.Title
	record.Updated = max(record.Updated, source.Updated)
	return changed
}
