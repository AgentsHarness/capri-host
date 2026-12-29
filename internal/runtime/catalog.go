package runtime

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"maps"
	"slices"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Single-store cursors stay opaque. With several
// catalogs, advance only stores that returned a continuation on the last page.
func (manager *Manager) storeList(ctx context.Context, opts capri.ListSessionsOpts) ([]any, string, map[string]any, error) {
	registry := manager.registry.Load()
	var previous map[string]string
	if len(registry.stores) > 1 && opts.Cursor != "" {
		if encoded, ok := strings.CutPrefix(opts.Cursor, "capri:"); ok {
			raw, err := base64.RawURLEncoding.DecodeString(encoded)
			if err != nil || json.Unmarshal(raw, &previous) != nil || len(previous) == 0 {
				return nil, "", nil, protocol.ErrInvalid
			}
		} else {
			return nil, "", nil, protocol.ErrInvalid
		}
	}
	var rows []any
	var meta map[string]any
	var firstErr error
	next := make(map[string]string)
	for _, store := range registry.stores {
		kind := store.Info().ID
		page := opts
		if previous != nil {
			page.Cursor = previous[kind]
			if page.Cursor == "" {
				continue
			}
		}
		items, cursor, extra, err := store.ListSessions(ctx, page)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if cursor != "" {
			next[kind] = cursor
		}
		if meta == nil || kind == registry.defaultID {
			meta = extra
		}
		rows = appendCatalogRows(rows, items, kind)
	}
	if len(registry.stores) == 1 {
		return rows, next[registry.stores[0].Info().ID], meta, firstErr
	}
	if len(next) == 0 {
		return rows, "", meta, firstErr
	}
	raw, err := json.Marshal(next)
	return rows, "capri:" + base64.RawURLEncoding.EncodeToString(raw), meta, err
}

// An opaque session ID cannot tell a client which runtime owns it. Tag
// every projection, without modifying any rows cached by the provider.
func appendCatalogRows(dst, items []any, runtimeID string) []any {
	if dst == nil {
		dst = make([]any, 0, len(items))
	}
	for _, raw := range items {
		if row, ok := raw.(map[string]any); ok && row != nil {
			row = maps.Clone(row)
			row["runtimeId"] = runtimeID
			raw = row
		}
		dst = append(dst, raw)
	}
	return dst
}

type workspaceCatalog interface {
	WorkspaceSummaries(context.Context, *int) (any, error)
}

// Shortlist by the same update time used when merging catalogs. Last activity
// breaks ties as it does in list. Bound the working set to two pages, so a
// small limit doesn't require formatting and sorting every indexed session.
func recentSessionRows(sessions []*session, limit int) []capri.SessionState {
	limit = min(limit, len(sessions))
	if limit <= 0 {
		return nil
	}
	type candidate struct {
		updated int64
		state   capri.SessionState
	}
	page := make([]candidate, 0, min(2*limit, len(sessions)))
	newestFirst := func(a, b candidate) int {
		if a.updated != b.updated {
			return cmp.Compare(b.updated, a.updated)
		}
		return cmp.Compare(b.state.LastActiveAt, a.state.LastActiveAt)
	}
	var cutoff *candidate
	for _, current := range sessions {
		current.mu.Lock()
		updated := current.record.Updated
		if cutoff == nil || updated > cutoff.updated || updated == cutoff.updated && current.lastActionAt > cutoff.state.LastActiveAt {
			page = append(page, candidate{updated, current.stateLocked()})
		}
		current.mu.Unlock()
		if len(page) == cap(page) {
			slices.SortFunc(page, newestFirst)
			page = page[:limit]
			cutoff = &page[limit-1]
		}
	}
	if len(page) > limit {
		slices.SortFunc(page, newestFirst)
	}
	rows := make([]capri.SessionState, limit)
	for i := range rows {
		rows[i] = page[i].state
	}
	return rows
}

// WorkspaceSummaries combines independently owned catalogs with indexed rows.
func (manager *Manager) WorkspaceSummaries(ctx context.Context, limit *int) (any, error) {
	registry := manager.registry.Load()
	manager.refreshArchives(ctx)
	var rows []capri.SessionState
	single := len(registry.stores) == 1
	if limit == nil {
		rows = manager.list("")
		single = single && len(rows) == 0
	} else {
		sessions := manager.sessionsFor(registry)
		rows = recentSessionRows(sessions, *limit)
		single = single && len(sessions) == 0
	}
	var envelope map[string]any
	payload := map[string]any{}
	var recent []any
	all := map[string]any{}
	allKeys := map[string]string{}
	canonicalCwd := func(raw string) string {
		norm := protocol.NormalizePath(raw)
		key := protocol.WorkspaceKey(norm)
		if existing, ok := allKeys[key]; ok {
			return existing
		}
		allKeys[key] = norm
		return norm
	}
	for _, store := range registry.stores {
		catalog, ok := store.(workspaceCatalog)
		if !ok {
			kind := store.Info().ID
			for _, row := range store.Snapshot().Roster {
				row.RuntimeID = kind
				rows = append(rows, row.SessionState)
			}
			continue
		}
		base, err := catalog.WorkspaceSummaries(ctx, limit)
		if err != nil {
			if single || protocol.Summarize(store).Ready {
				return nil, err
			}
			continue
		}
		if wrapped, ok := base.(map[string]any); ok && wrapped["result"] != nil {
			if single {
				envelope = maps.Clone(wrapped)
			}
			base = wrapped["result"]
		}
		kind := store.Info().ID
		if limit != nil {
			items, ok := base.([]any)
			if !ok {
				return nil, protocol.ErrUnsupported
			}
			recent = appendCatalogRows(recent, items, kind)
			continue
		}
		data, _ := base.(map[string]any)
		if single && data != nil {
			payload = maps.Clone(data)
		}
		groups, _ := data["all_sessions"].(map[string]any)
		for cwd, group := range groups {
			items, _ := group.([]any)
			target := canonicalCwd(cwd)
			existing, _ := all[target].([]any)
			all[target] = appendCatalogRows(existing, items, kind)
		}
	}
	// A single catalog retains its original ordering, metadata and envelope.
	var result any = recent
	if limit == nil {
		for _, row := range rows {
			target := canonicalCwd(row.Cwd)
			group, _ := all[target].([]any)
			all[target] = append(group, summary(row))
		}
		payload["all_sessions"] = all
		result = payload
	} else if !single || len(rows) > 0 {
		result = recentSummaries(recent, rows, *limit)
	}
	if envelope != nil {
		envelope["result"] = result
		return envelope, nil
	}
	return result, nil
}
