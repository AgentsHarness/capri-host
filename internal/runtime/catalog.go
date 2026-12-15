package runtime

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"maps"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Single-store cursors stay opaque and byte-for-byte compatible. With several
// catalogs, advance only stores that returned a continuation on the last page.
func (manager *Manager) storeList(ctx context.Context, opts capri.ListSessionsOpts) ([]any, string, map[string]any, error) {
	var previous map[string]string
	if len(manager.stores) > 1 && opts.Cursor != "" {
		if encoded, ok := strings.CutPrefix(opts.Cursor, "capri:"); ok {
			raw, err := base64.RawURLEncoding.DecodeString(encoded)
			if err != nil || json.Unmarshal(raw, &previous) != nil || len(previous) == 0 {
				return nil, "", nil, protocol.ErrInvalid
			}
		} else if manager.legacy != nil {
			previous = map[string]string{manager.legacy.Info().ID: opts.Cursor}
		} else {
			return nil, "", nil, protocol.ErrInvalid
		}
	}
	var rows []any
	var meta map[string]any
	var firstErr error
	next := make(map[string]string)
	for _, store := range manager.stores {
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
		if meta == nil || kind == manager.defaultID {
			meta = extra
		}
		rows = appendCatalogRows(rows, items, kind)
	}
	if len(manager.stores) == 1 {
		return rows, next[manager.stores[0].Info().ID], meta, firstErr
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

// WorkspaceSummaries combines independently owned catalogs with indexed rows.
func (manager *Manager) WorkspaceSummaries(ctx context.Context, limit *int) (any, error) {
	rows := manager.list("")
	single := len(manager.stores) == 1 && len(rows) == 0
	var envelope map[string]any
	payload := map[string]any{}
	var recent []any
	all := map[string]any{}
	for _, store := range manager.stores {
		catalog, ok := store.(workspaceCatalog)
		if !ok {
			for _, row := range store.Snapshot().Roster {
				row.RuntimeID = store.Info().ID
				rows = append(rows, row)
			}
			continue
		}
		base, err := catalog.WorkspaceSummaries(ctx, limit)
		if err != nil {
			if single || store.Snapshot().Ready {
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
			existing, _ := all[cwd].([]any)
			all[cwd] = appendCatalogRows(existing, items, kind)
		}
	}
	// A single catalog retains its original ordering, metadata and envelope.
	var result any = recent
	if limit == nil {
		for _, row := range rows {
			group, _ := all[row.Cwd].([]any)
			all[row.Cwd] = append(group, summary(row))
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
