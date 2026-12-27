package grok

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type archivedRecord struct {
	ID      string `json:"id"`
	Cwd     string `json:"cwd"`
	Title   string `json:"title,omitempty"`
	Updated int64  `json:"updated"`
}

type archiveStore struct {
	mu      sync.Mutex
	file    string
	loaded  bool
	records map[string]archivedRecord
}

func newArchiveStore(file string) *archiveStore {
	return &archiveStore{file: file, records: make(map[string]archivedRecord)}
}

func (s *archiveStore) loadLocked() error {
	if s.loaded {
		return nil
	}
	s.records = make(map[string]archivedRecord)
	if s.file == "" {
		s.loaded = true
		return nil
	}
	data, err := os.ReadFile(s.file)
	if errors.Is(err, os.ErrNotExist) {
		s.loaded = true
		return nil
	}
	if err != nil {
		return err
	}
	var list []archivedRecord
	if err := json.Unmarshal(data, &list); err != nil {
		return err
	}
	for _, r := range list {
		if r.ID != "" && filepath.IsAbs(r.Cwd) {
			s.records[r.ID] = r
		}
	}
	s.loaded = true
	return nil
}

func (s *archiveStore) saveLocked() error {
	if s.file == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(s.file), 0o700); err != nil {
		return err
	}
	list := make([]archivedRecord, 0, len(s.records))
	for _, r := range s.records {
		list = append(list, r)
	}
	slices.SortFunc(list, func(a, b archivedRecord) int {
		if c := cmp.Compare(b.Updated, a.Updated); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	raw, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(s.file), ".grok-archived-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, s.file); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

func (d *Driver) archive() *archiveStore {
	if d.archives == nil {
		return nil
	}
	return d.archives
}

func (r archivedRecord) discovered() protocol.DiscoveredSession {
	return protocol.DiscoveredSession{
		HistorySource: protocol.HistorySource{
			ID:       r.ID,
			NativeID: r.ID,
			Cwd:      filepath.Clean(r.Cwd),
		},
		Title:   r.Title,
		Created: r.Updated,
		Updated: r.Updated,
	}
}

func (d *Driver) archivedIDs() map[string]bool {
	s := d.archive()
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.loadLocked(); err != nil || len(s.records) == 0 {
		return nil
	}
	out := make(map[string]bool, len(s.records))
	for id := range s.records {
		out[id] = true
	}
	return out
}

func (d *Driver) ArchivedSessions(ctx context.Context) ([]protocol.DiscoveredSession, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s := d.archive()
	if s == nil {
		return []protocol.DiscoveredSession{}, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.loadLocked(); err != nil {
		return nil, err
	}
	out := make([]protocol.DiscoveredSession, 0, len(s.records))
	for _, r := range s.records {
		out = append(out, r.discovered())
	}
	slices.SortFunc(out, func(a, b protocol.DiscoveredSession) int {
		if c := cmp.Compare(b.Updated, a.Updated); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return out, nil
}

func (d *Driver) ChangeArchive(ctx context.Context, source protocol.HistorySource, action string) (protocol.DiscoveredSession, error) {
	if source.ID == "" || !filepath.IsAbs(source.Cwd) {
		return protocol.DiscoveredSession{}, protocol.ErrInvalid
	}
	s := d.archive()
	if s == nil {
		return protocol.DiscoveredSession{}, protocol.ErrUnsupported
	}
	switch action {
	case capri.DeleteVisibleSession:
		if d.Bridge == nil {
			return protocol.DiscoveredSession{}, protocol.ErrUnsupported
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if err := s.loadLocked(); err != nil {
			return protocol.DiscoveredSession{}, err
		}
		if _, archived := s.records[source.ID]; archived {
			return protocol.DiscoveredSession{}, protocol.ErrConflict
		}
		if err := d.Bridge.DeleteVisibleSession(ctx, source.ID, source.Cwd); err != nil {
			return protocol.DiscoveredSession{}, err
		}
		return archivedRecord{ID: source.ID, Cwd: source.Cwd, Updated: time.Now().UnixMilli()}.discovered(), nil

	case capri.ArchiveSession:
		var rec archivedRecord
		rec.ID = source.ID
		rec.Cwd = filepath.Clean(source.Cwd)
		rec.Updated = time.Now().UnixMilli()
		if d.Bridge != nil {
			if st := d.SessionStateOf(source.ID); st != nil {
				if st.Busy || st.AwaitingInput {
					return protocol.DiscoveredSession{}, protocol.ErrBusy
				}
				rec.Title = st.Title
				if st.UpdatedAt != "" {
					if parsed, err := time.Parse(time.RFC3339Nano, st.UpdatedAt); err == nil {
						rec.Updated = parsed.UnixMilli()
					}
				}
			}
			if d.HasSession(source.ID) {
				if _, err := d.CloseSession(ctx, source.ID); err != nil {
					return protocol.DiscoveredSession{}, err
				}
			}
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if err := s.loadLocked(); err != nil {
			return protocol.DiscoveredSession{}, err
		}
		s.records[rec.ID] = rec
		if err := s.saveLocked(); err != nil {
			delete(s.records, rec.ID)
			return protocol.DiscoveredSession{}, err
		}
		return rec.discovered(), nil

	case capri.RestoreSession:
		s.mu.Lock()
		defer s.mu.Unlock()
		if err := s.loadLocked(); err != nil {
			return protocol.DiscoveredSession{}, err
		}
		rec, ok := s.records[source.ID]
		if !ok {
			return protocol.DiscoveredSession{}, protocol.ErrNotFound
		}
		if !protocol.SameWorkspace(rec.Cwd, source.Cwd) {
			return protocol.DiscoveredSession{}, protocol.ErrConflict
		}
		delete(s.records, source.ID)
		if err := s.saveLocked(); err != nil {
			s.records[source.ID] = rec
			return protocol.DiscoveredSession{}, err
		}
		return rec.discovered(), nil

	case capri.DeleteArchivedSession:
		s.mu.Lock()
		if err := s.loadLocked(); err != nil {
			s.mu.Unlock()
			return protocol.DiscoveredSession{}, err
		}
		rec, ok := s.records[source.ID]
		s.mu.Unlock()
		if !ok {
			return protocol.DiscoveredSession{}, protocol.ErrNotFound
		}
		if !protocol.SameWorkspace(rec.Cwd, source.Cwd) {
			return protocol.DiscoveredSession{}, protocol.ErrConflict
		}
		if d.Bridge != nil {
			if _, err := d.Bridge.SessionDelete(ctx, source.ID); err != nil {
				return protocol.DiscoveredSession{}, err
			}
		}
		s.mu.Lock()
		delete(s.records, source.ID)
		err := s.saveLocked()
		s.mu.Unlock()
		if err != nil {
			return protocol.DiscoveredSession{}, err
		}
		return rec.discovered(), nil

	default:
		return protocol.DiscoveredSession{}, protocol.ErrInvalid
	}
}

func (d *Driver) ListSessions(ctx context.Context, opts ...capri.ListSessionsOpts) ([]any, string, map[string]any, error) {
	if d.Bridge == nil {
		return nil, "", nil, protocol.ErrUnsupported
	}
	rows, cursor, meta, err := d.Bridge.ListSessions(ctx, opts...)
	if err != nil {
		return rows, cursor, meta, err
	}
	hidden := d.archivedIDs()
	if len(hidden) == 0 {
		return rows, cursor, meta, nil
	}
	filtered := make([]any, 0, len(rows))
	for _, item := range rows {
		if m, ok := item.(map[string]any); ok {
			if sid, _ := m["sessionId"].(string); hidden[sid] {
				continue
			}
		}
		filtered = append(filtered, item)
	}
	return filtered, cursor, meta, nil
}

func (d *Driver) SessionDelete(ctx context.Context, sessionID string) (map[string]any, error) {
	if d.Bridge == nil {
		return nil, protocol.ErrUnsupported
	}
	res, err := d.Bridge.SessionDelete(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if s := d.archive(); s != nil {
		s.mu.Lock()
		if loadErr := s.loadLocked(); loadErr == nil {
			if _, ok := s.records[sessionID]; ok {
				delete(s.records, sessionID)
				_ = s.saveLocked()
			}
		}
		s.mu.Unlock()
	}
	return res, nil
}
