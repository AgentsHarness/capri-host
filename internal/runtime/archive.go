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
	if len(manager.archives) == 0 || ctx.Err() != nil {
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
	if len(manager.archives) == 0 || !manager.reserved(id) {
		return
	}
	if _, exists := manager.lookup(id); exists {
		return
	}
	if manager.archives[id[:strings.LastIndexByte(id, '_')]] != nil {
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
		for kind, archive := range manager.archives {
			wg.Go(func() {
				started := time.Now().UnixMilli()
				sources, err := archive.ArchiveSessions(ctx)
				if err != nil {
					if !errors.Is(err, context.Canceled) {
						log.Printf("读取 %s 原生会话目录失败 %v", kind, err)
					}
					return
				}
				if ctx.Err() == nil && manager.mergeArchive(kind, archive, sources, started) {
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

// Merge by native identity. Capri-created records keep their public ID,
// preferences and local transcript. External records need no on-disk copy.
func (manager *Manager) mergeArchive(kind string, archive protocol.SessionArchive, sources []protocol.DiscoveredSession, started int64) bool {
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
	if manager.closed {
		return false
	}
	changed := false
	for id, current := range manager.sessions {
		current.mu.Lock()
		record := current.record
		if record.Runtime != kind || record.NativeID == "" {
			current.mu.Unlock()
			continue
		}
		source, exists := byNative[record.NativeID]
		delete(byNative, record.NativeID)
		if current.closed || current.active != nil || current.manual != nil || !current.compactAt.IsZero() || len(current.pending) > 0 || len(current.queue) > 0 || !current.op.TryLock() {
			current.mu.Unlock()
			continue
		}
		if !exists {
			// A branch may be registered between the native list and this merge.
			if record.NativeReplay && record.Updated < started && current.peer == nil && !current.indexPending {
				current.closed = true
				delete(manager.sessions, id)
				changed = true
			}
		} else if source.Title != "" && filepath.Clean(source.Cwd) == filepath.Clean(record.Cwd) {
			changed = current.mergeArchiveRecord(source) || changed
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
		record := Record{ID: source.ID, NativeID: source.NativeID, Runtime: kind, Cwd: filepath.Clean(source.Cwd), Title: source.Title,
			NativeReplay: true, Persisted: true, Created: source.Created, Updated: source.Updated}
		current := manager.newSession(record)
		current.archiveUpdated = source.Updated
		manager.sessions[source.ID] = current
		changed = true
	}
	return changed
}

// Caller holds op and mu. Only a later native write supersedes a local
// transcript. Opening an imported thread for reading never changes its title.
func (current *session) mergeArchiveRecord(source protocol.DiscoveredSession) bool {
	record := &current.record
	previous := current.archiveUpdated
	current.archiveUpdated = source.Updated
	newer := source.Updated > record.Updated
	if !record.NativeReplay && !newer {
		return false
	}
	changed := record.Title != source.Title || newer || !record.NativeReplay
	if changed || previous != source.Updated {
		current.archiveRevision++
		current.archiveData = nil
		if newer && current.peer != nil {
			current.archiveStale = true
		}
	}
	record.NativeReplay, record.Persisted = true, true
	record.Title = source.Title
	record.Updated = max(record.Updated, source.Updated)
	return changed
}
