package runtime

import (
	"cmp"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (m *Manager) library(kind, grant string) (protocol.SessionLibrary, error) {
	driver := m.registry.Load().drivers[kind]
	library, ok := driver.(protocol.SessionLibrary)
	if !ok || !m.runtimeInfo(driver).Capabilities[grant] {
		return nil, protocol.ErrUnsupported
	}
	return library, nil
}

func (m *Manager) storeArchive(kind, grant string) (protocol.StoreArchive, error) {
	driver := m.registry.Load().drivers[kind]
	archive, ok := driver.(protocol.StoreArchive)
	if !ok || !m.runtimeInfo(driver).Capabilities[grant] {
		return nil, protocol.ErrUnsupported
	}
	return archive, nil
}

func (m *Manager) storeSearch(kind, grant string) (protocol.StoreSearch, error) {
	driver := m.registry.Load().drivers[kind]
	search, ok := driver.(protocol.StoreSearch)
	if !ok || !m.runtimeInfo(driver).Capabilities[grant] {
		return nil, protocol.ErrUnsupported
	}
	return search, nil
}

func (m *Manager) SessionPlan(_ context.Context, sessionID, cwd string) (string, error) {
	if sessionID == "" || cwd == "" {
		return "", protocol.ErrInvalid
	}
	owner, err := m.owner(sessionID, true)
	if err != nil {
		return "", err
	}
	if !m.runtimeInfo(owner.driver).Capabilities[capri.SessionPlan] {
		return "", protocol.ErrUnsupported
	}
	reader, ok := owner.driver.(protocol.PlanReader)
	if !ok {
		return "", protocol.ErrUnsupported
	}
	content, ok := reader.SessionPlan(sessionID, cwd)
	if !ok {
		return "", nil
	}
	return content, nil
}

func nativeHit(kind string, s protocol.DiscoveredSession) capri.NativeSessionHit {
	return capri.NativeSessionHit{SessionID: s.ID, RuntimeID: kind, Cwd: s.Cwd, Summary: s.Title, UpdatedAt: time.UnixMilli(s.Updated).UTC().Format(time.RFC3339Nano)}
}

func (m *Manager) SearchHistory(ctx context.Context, req capri.NativeSearchRequest) ([]capri.NativeSessionHit, error) {
	hits, _, err := m.StreamHistory(ctx, req, nil)
	return hits, err
}

func (m *Manager) StreamHistory(ctx context.Context, req capri.NativeSearchRequest, partial func([]capri.NativeSessionHit)) ([]capri.NativeSessionHit, bool, error) {
	req.Query = strings.TrimSpace(req.Query)
	if req.Query == "" || len(req.Query) > 65536 || req.Limit < 0 || req.Limit > 100 {
		return nil, false, protocol.ErrInvalid
	}
	if req.Limit == 0 {
		req.Limit = 20
	}
	if search, err := m.storeSearch(req.RuntimeID, capri.NativeHistorySearch); err == nil {
		hits, bootstrapping, err := search.SearchHistory(ctx, req.Query, req.Limit)
		if err != nil {
			return nil, false, err
		}
		if hits == nil {
			hits = []capri.NativeSessionHit{}
		}
		return hits, bootstrapping, nil
	}
	library, err := m.library(req.RuntimeID, capri.NativeHistorySearch)
	if err != nil {
		return nil, false, err
	}
	m.refreshArchives(ctx)
	var publish func([]protocol.HistoryMatch)
	if partial != nil {
		publish = func(matches []protocol.HistoryMatch) {
			if hits := m.visibleHits(req, matches); len(hits) > 0 && ctx.Err() == nil {
				partial(hits)
			}
		}
	}
	matches, err := library.SearchHistory(ctx, req.Query, req.Limit, publish)
	if err != nil {
		return nil, false, err
	}
	return m.visibleHits(req, matches), false, nil
}

func (m *Manager) visibleHits(req capri.NativeSearchRequest, matches []protocol.HistoryMatch) []capri.NativeSessionHit {
	// Only return searchable roots in the same visible catalog. In particular,
	// skip hidden aliases, subagents, and threads archived during the search.
	m.mu.RLock()
	defer m.mu.RUnlock()
	visible := make(map[string]Record)
	for _, current := range m.sessions {
		current.mu.Lock()
		r := current.record
		if !current.closed && r.Runtime == req.RuntimeID && r.NativeID != "" {
			visible[r.NativeID] = r
		}
		current.mu.Unlock()
	}
	// Explicit Host titles are absent from native search, including for
	// sessions outside the browser's currently loaded page.
	var local []protocol.HistoryMatch
	query := strings.ToLower(req.Query)
	for _, r := range visible {
		if r.LocalTitle && strings.Contains(strings.ToLower(r.Title), query) {
			local = append(local, protocol.HistoryMatch{DiscoveredSession: protocol.DiscoveredSession{
				HistorySource: r.source(0), Title: r.Title, Updated: r.Updated,
			}})
		}
	}
	if len(local) > 0 {
		matches = append(local, matches...)
		slices.SortStableFunc(matches, func(a, b protocol.HistoryMatch) int { return cmp.Compare(b.Updated, a.Updated) })
	}
	hits := []capri.NativeSessionHit{}
	for _, match := range matches {
		r, ok := visible[match.NativeID]
		if !ok || !protocol.SameWorkspace(r.Cwd, match.Cwd) {
			continue
		}
		hit := nativeHit(req.RuntimeID, match.DiscoveredSession)
		hit.SessionID, hit.Cwd = r.ID, r.Cwd
		hit.Summary = cmp.Or(r.Title, hit.Summary)
		hit.Snippet = match.Snippet
		hits = append(hits, hit)
		delete(visible, match.NativeID)
		if len(hits) >= req.Limit {
			break
		}
	}
	return hits
}

func (m *Manager) ArchivedSessions(ctx context.Context, kind string) ([]capri.NativeSessionHit, error) {
	if sa, err := m.storeArchive(kind, capri.NativeArchive); err == nil {
		sources, err := sa.ArchivedSessions(ctx)
		if err != nil {
			return nil, err
		}
		rows := make([]capri.NativeSessionHit, 0, len(sources))
		for _, s := range sources {
			if s.ID != "" && filepath.IsAbs(s.Cwd) {
				rows = append(rows, nativeHit(kind, s))
			}
		}
		slices.SortStableFunc(rows, func(a, b capri.NativeSessionHit) int { return strings.Compare(b.UpdatedAt, a.UpdatedAt) })
		return rows, nil
	}
	library, err := m.library(kind, capri.NativeArchive)
	if err != nil {
		return nil, err
	}
	m.libraryMu.RLock()
	defer m.libraryMu.RUnlock()
	sources, err := library.ArchivedSessions(ctx)
	if err != nil {
		return nil, err
	}
	m.mu.RLock()
	activeNative := make(map[string]bool)
	for _, current := range m.sessions {
		current.mu.Lock()
		if !current.closed && current.record.Runtime == kind && current.record.NativeID != "" {
			activeNative[current.record.NativeID] = true
		}
		current.mu.Unlock()
	}
	m.mu.RUnlock()
	rows := []capri.NativeSessionHit{}
	for _, s := range sources {
		if s.NativeID != "" && !activeNative[s.NativeID] && s.ID == library.ArchiveID(s.NativeID) && m.reserved(s.ID) && filepath.IsAbs(s.Cwd) {
			rows = append(rows, nativeHit(kind, s))
		}
	}
	slices.SortStableFunc(rows, func(a, b capri.NativeSessionHit) int { return strings.Compare(b.UpdatedAt, a.UpdatedAt) })
	return rows, nil
}

// Archive and restore serialize with native catalog scans. Otherwise a scan
// started before the native move could immediately recreate the old alias.
func (m *Manager) ChangeArchive(ctx context.Context, req capri.ArchiveChange) (capri.NativeSessionHit, error) {
	var empty capri.NativeSessionHit
	if req.RuntimeID == "" || req.SessionID == "" || !filepath.IsAbs(req.Cwd) {
		return empty, protocol.ErrInvalid
	}
	m.libraryMu.Lock()
	defer m.libraryMu.Unlock()
	if err := ctx.Err(); err != nil {
		return empty, err
	}
	if req.Action == capri.DeleteVisibleSession {
		return m.deleteVisible(ctx, req)
	}
	if sa, err := m.storeArchive(req.RuntimeID, capri.NativeArchive); err == nil {
		switch req.Action {
		case capri.ArchiveSession, capri.RestoreSession:
		case capri.DeleteArchivedSession:
			if _, err := m.storeArchive(req.RuntimeID, capri.NativeDelete); err != nil {
				return empty, err
			}
		default:
			return empty, protocol.ErrInvalid
		}
		updated, err := sa.ChangeArchive(ctx, protocol.HistorySource{ID: req.SessionID, NativeID: req.SessionID, Cwd: req.Cwd}, req.Action)
		if err != nil {
			return empty, err
		}
		m.bus.Publish(capri.Event{"type": "sessions_changed"})
		return nativeHit(req.RuntimeID, updated), nil
	}
	library, err := m.library(req.RuntimeID, capri.NativeArchive)
	if err != nil {
		return empty, err
	}
	switch req.Action {
	case capri.ArchiveSession:
		return m.archiveVisible(ctx, library, req)
	case capri.RestoreSession:
	case capri.DeleteArchivedSession:
		if _, err := m.library(req.RuntimeID, capri.NativeDelete); err != nil {
			return empty, err
		}
	default:
		return empty, protocol.ErrInvalid
	}
	// Resolve a fresh archived root, never a native ID provided by a browser.
	sources, err := library.ArchivedSessions(ctx)
	if err != nil {
		return empty, err
	}
	for _, s := range sources {
		if s.ID != req.SessionID || !protocol.SameWorkspace(s.Cwd, req.Cwd) || !m.reserved(s.ID) || s.NativeID == "" || library.ArchiveID(s.NativeID) != s.ID {
			continue
		}
		if req.Action == capri.DeleteArchivedSession {
			err := m.deleteArchived(req.RuntimeID, s, func() error {
				return library.ChangeArchive(ctx, s.HistorySource, req.Action)
			})
			if err != nil {
				return empty, err
			}
			m.bus.Publish(capri.Event{"type": "sessions_changed"})
			return nativeHit(req.RuntimeID, s), nil
		}
		if err := library.ChangeArchive(ctx, s.HistorySource, req.Action); err != nil {
			return empty, err
		}
		defer m.bus.Publish(capri.Event{"type": "sessions_changed"})
		if err := os.Remove(filepath.Join(m.dir, s.ID+".hidden")); err != nil && !os.IsNotExist(err) {
			return empty, err
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.closed {
			return empty, protocol.ErrConflict
		}
		record, err := m.restoreRecord(req.RuntimeID, s)
		if err != nil {
			return empty, err
		}
		current := m.newSession(record)
		current.archiveUpdated = s.Updated
		m.sessions[record.ID] = current
		s.ID, s.Cwd = record.ID, record.Cwd
		return nativeHit(req.RuntimeID, s), nil
	}
	return empty, protocol.ErrNotFound
}

func (m *Manager) archiveVisible(ctx context.Context, library protocol.SessionLibrary, req capri.ArchiveChange) (capri.NativeSessionHit, error) {
	var empty capri.NativeSessionHit
	_, src, release, err := m.historyOwner(ctx, req.SessionID, req.RuntimeID, req.Cwd, true)
	if err != nil {
		return empty, err
	}
	defer release()
	current, ok := m.lookup(src.ID)
	if !ok || src.NativeID == "" {
		return empty, protocol.ErrNotFound
	}
	current.mu.Lock()
	record := current.record
	busy := len(current.queue) > 0 || current.settling || len(current.pending) > 0 || current.hasLiveResources()
	current.mu.Unlock()
	if busy {
		return empty, protocol.ErrBusy
	}
	archiveID := library.ArchiveID(src.NativeID)
	if !m.reserved(archiveID) {
		return empty, protocol.ErrConflict
	}
	// Park an existing index by its opaque archive ID. Its public ID, preferences
	// and any Host-only history survive restoration without copying a transcript.
	original := current.path(".json")
	parked := filepath.Join(m.dir, archiveID+".archived")
	if _, err := os.Lstat(parked); !os.IsNotExist(err) {
		return empty, protocol.ErrConflict
	}
	current.stop()
	moveErr := os.Rename(original, parked)
	if moveErr != nil && !os.IsNotExist(moveErr) {
		return empty, moveErr
	}
	if err := library.ChangeArchive(ctx, src, req.Action); err != nil {
		if moveErr == nil {
			err = errors.Join(err, os.Rename(parked, original))
		}
		return empty, err
	}
	current.mu.Lock()
	current.closed = true
	current.mu.Unlock()
	m.mu.Lock()
	delete(m.sessions, src.ID)
	m.mu.Unlock()
	current.changed()
	src.ID = archiveID
	return nativeHit(req.RuntimeID, protocol.DiscoveredSession{HistorySource: src, Title: record.Title, Updated: record.Updated}), nil
}

// Called with m.mu held, also when the user restored the session externally.
func (m *Manager) restoreRecord(kind string, s protocol.DiscoveredSession) (Record, error) {
	path := filepath.Join(m.dir, s.ID+".archived")
	r, err := readRecord(path)
	if os.IsNotExist(err) {
		r = Record{ID: s.ID, NativeID: s.NativeID, WorkspaceRoots: s.Roots, Runtime: kind, Cwd: filepath.Clean(s.Cwd), Title: s.Title, NativeReplay: true, Persisted: true, Created: s.Created, Updated: s.Updated}
	} else if err != nil {
		return Record{}, err
	}
	if !m.reserved(r.ID) || !strings.HasPrefix(r.ID, kind+"_") || r.Runtime != kind || r.NativeID != s.NativeID || !protocol.SameWorkspace(r.Cwd, s.Cwd) || m.sessions[r.ID] != nil || m.storeClaims(r.ID) {
		return Record{}, protocol.ErrConflict
	}
	if err == nil {
		if err := os.Rename(path, filepath.Join(m.dir, r.ID+".json")); err != nil {
			return Record{}, err
		}
		r.Title = cmp.Or(s.Title, r.Title)
	}
	return r, nil
}

func (m *Manager) deleteArchived(kind string, s protocol.DiscoveredSession, remove func() error) error {
	path := filepath.Join(m.dir, s.ID+".archived")
	r, err := readRecord(path)
	if os.IsNotExist(err) {
		return remove()
	}
	if err != nil {
		return err
	}
	if !m.reserved(r.ID) || r.Runtime != kind || !strings.HasPrefix(r.ID, kind+"_") || r.NativeID != s.NativeID || !protocol.SameWorkspace(r.Cwd, s.Cwd) {
		return protocol.ErrConflict
	}
	return m.removeNativeFiles(remove, path, filepath.Join(m.dir, r.ID+".jsonl"))
}
