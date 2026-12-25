package rpc

import (
	"context"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Reuse the selected app-server (including DSH's live search index) or
// borrow a short-lived one. Never open a new conversation for a list read.
func (d *Driver) withCatalog(ctx context.Context, fn func(*stdio.Client) error) error {
	d.start.Lock()
	defer d.start.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	client, err := d.connect(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if d.unused() {
			client.Close()
		}
	}()
	return fn(client)
}

func (d *Driver) SearchHistory(ctx context.Context, query string, limit int, partial func([]protocol.HistoryMatch)) ([]protocol.HistoryMatch, error) {
	if strings.TrimSpace(query) == "" || limit < 1 || limit > 100 {
		return nil, protocol.ErrInvalid
	}
	if d.Kind == "agy" {
		return d.searchAGYHistory(ctx, query, limit)
	}
	var hits []protocol.HistoryMatch
	err := d.withCatalog(ctx, func(client *stdio.Client) error {
		if d.Kind == "dsh" {
			result, err := call(client, ctx, "_capri/search", object{"query": query, "limit": limit})
			if err != nil {
				return err
			}
			rows, ok := result["items"].([]any)
			if !ok {
				return protocol.ErrConflict
			}
			for _, raw := range rows {
				item := stdio.Map(raw)
				source := d.discovered(stdio.Text(item["id"]), stdio.Text(item["cwd"]), "", "", 0, number(item["updated"]))
				hits = append(hits, protocol.HistoryMatch{DiscoveredSession: source, Snippet: stdio.Text(item["snippet"])})
			}
			return nil
		}
		result, err := d.searchCodexHistory(ctx, client, object{"searchTerm": query, "limit": limit, "archived": false, "sourceKinds": codexRootKinds}, partial)
		if err != nil {
			return err
		}
		rows, ok := result["data"].([]any)
		if !ok {
			return protocol.ErrConflict
		}
		hits = d.codexMatches(rows)
		return nil
	})
	return hits, err
}

func (d *Driver) codexMatches(rows []any) []protocol.HistoryMatch {
	var hits []protocol.HistoryMatch
	for _, raw := range rows {
		item := stdio.Map(raw)
		if source, ok := d.codexLibraryRow(stdio.Map(item["thread"])); ok {
			hits = append(hits, protocol.HistoryMatch{DiscoveredSession: source, Snippet: stdio.Text(item["snippet"])})
		}
	}
	return hits
}

var codexRootKinds = []string{"cli", "vscode", "exec", "appServer"}

func (d *Driver) codexLibraryRow(thread object) (protocol.DiscoveredSession, bool) {
	id, cwd := stdio.Text(thread["id"]), stdio.Text(thread["cwd"])
	if id == "" || !filepath.IsAbs(cwd) || !codexRoot(thread) || thread["attachedToThreadId"] != nil {
		return protocol.DiscoveredSession{}, false
	}
	return d.discovered(id, cwd, stdio.Text(thread["name"]), stdio.Text(thread["preview"]), number(thread["createdAt"])*1000, number(thread["updatedAt"])*1000), true
}

func (d *Driver) ArchivedSessions(ctx context.Context) ([]protocol.DiscoveredSession, error) {
	if d.Kind == "agy" {
		return nil, protocol.ErrUnsupported
	}
	if d.Kind == "dsh" {
		home, err := d.archiveHome()
		if err != nil {
			return nil, err
		}
		return d.dshCatalogSessions(ctx, home, "", true)
	}
	var rows []protocol.DiscoveredSession
	err := d.withCatalog(ctx, func(client *stdio.Client) error {
		threads, err := codexPages(ctx, client, "thread/list", object{"archived": true, "sourceKinds": codexRootKinds})
		if err != nil {
			return err
		}
		for _, t := range threads {
			if source, ok := d.codexLibraryRow(t); ok {
				rows = append(rows, source)
			}
		}
		return nil
	})
	return rows, err
}

func (d *Driver) ChangeArchive(ctx context.Context, source protocol.HistorySource, action string) error {
	if source.NativeID == "" || !filepath.IsAbs(source.Cwd) {
		return protocol.ErrInvalid
	}
	if d.Kind == "agy" {
		return protocol.ErrUnsupported
	}
	method := ""
	switch action {
	case capri.ArchiveSession:
		method = "archive"
	case capri.RestoreSession:
		method = "unarchive"
	case capri.DeleteArchivedSession:
		if d.Kind == "dsh" {
			return d.deleteArchivedDSH(ctx, source)
		}
		if d.Kind != "codex" {
			return protocol.ErrUnsupported
		}
		method = "delete"
	default:
		return protocol.ErrInvalid
	}
	return d.withCatalog(ctx, func(client *stdio.Client) error {
		if d.Kind == "dsh" {
			result, err := call(client, ctx, "_capri/"+method, object{"sessionId": source.NativeID})
			if err != nil {
				return err
			}
			if result["sessionId"] != source.NativeID || result["archived"] != (action == capri.ArchiveSession) {
				return protocol.ErrConflict
			}
			return nil
		}
		result, err := call(client, ctx, "thread/"+method, object{"threadId": source.NativeID})
		if err != nil {
			return err
		}
		if action == capri.RestoreSession && stdio.Map(result["thread"])["id"] != source.NativeID {
			return protocol.ErrConflict
		}
		return nil
	})
}
