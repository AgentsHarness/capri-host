package rpc

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func (d *Driver) agySessions(ctx context.Context) ([]protocol.DiscoveredSession, error) {
	if d.archiveClosed.Load() {
		return nil, context.Canceled
	}
	// A cold ACP server may spend seconds authenticating. Read the CLI's
	// summary index directly during the Host's periodic roster scans.
	index, err := d.agySummaryPath()
	if err != nil {
		return nil, err
	}
	sessions, err := d.agyIndex(ctx, index)
	if err == nil || ctx.Err() != nil {
		return sessions, err
	}
	// Versions with another storage layout still expose ACP session/list.
	return d.listAGY(ctx)
}

func (d *Driver) agySummaryPath() (string, error) {
	home, err := d.agyHome()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".gemini", "antigravity-cli", "conversation_summaries.db"), nil
}

func agyWorkspacePath(uri string) (string, bool) {
	workspace, err := url.Parse(uri)
	if err != nil || workspace.Scheme != "file" || workspace.Host != "" && workspace.Host != "localhost" || strings.ContainsRune(workspace.Path, 0) {
		return "", false
	}
	cwd := workspace.Path
	if runtime.GOOS == "windows" {
		cwd = strings.TrimPrefix(cwd, "/")
	}
	cwd = protocol.NormalizePath(cwd)
	return cwd, filepath.IsAbs(cwd)
}

func (d *Driver) searchAGYHistory(ctx context.Context, query string, limit int) ([]protocol.HistoryMatch, error) {
	if d.archiveClosed.Load() {
		return nil, context.Canceled
	}
	path, err := d.agySummaryPath()
	if err != nil {
		return nil, err
	}
	hits, err := d.searchAGYIndex(ctx, path, query, limit)
	if err == nil || ctx.Err() != nil {
		return hits, err
	}
	// Older layouts only expose titles through session/list.
	sessions, err := d.listAGY(ctx)
	if err != nil {
		return nil, err
	}
	needle := strings.ToLower(query)
	hits = nil
	for _, source := range sessions {
		if strings.Contains(strings.ToLower(source.Title), needle) {
			hits = append(hits, protocol.HistoryMatch{DiscoveredSession: source})
			if len(hits) >= limit {
				break
			}
		}
	}
	return hits, nil
}

func (d *Driver) agyIndex(ctx context.Context, path string) ([]protocol.DiscoveredSession, error) {
	var sessions []protocol.DiscoveredSession
	err := d.visitAGYIndex(ctx, path, func(source protocol.DiscoveredSession, _ string) bool {
		sessions = append(sessions, source)
		return true
	})
	return sessions, err
}

func (d *Driver) visitAGYIndex(ctx context.Context, path string, visit func(protocol.DiscoveredSession, string) bool) error {
	db, err := archiveDB(path)
	if err != nil {
		return err
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, `SELECT conversation_id, workspace_uris, coalesce(title,''), coalesce(preview,''),
        coalesce(CAST(unixepoch(last_modified_time, 'subsec') * 1000 AS INTEGER),0) as modified
        FROM conversation_summaries
        WHERE step_count > 0 AND parent_conversation_id = '' AND nesting_depth = 0
        AND app_data_dir = 'antigravity-cli' ORDER BY modified DESC, conversation_id`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, raw, title, preview string
		var modified int64
		if err := rows.Scan(&id, &raw, &title, &preview, &modified); err != nil {
			return err
		}
		var uris []string
		if id == "" || json.Unmarshal([]byte(raw), &uris) != nil || len(uris) == 0 {
			continue
		}
		cwd, ok := agyWorkspacePath(uris[0])
		if !ok {
			continue
		}
		source := d.discovered(id, cwd, title, preview, modified, modified)
		for _, uri := range uris[1:] {
			if dir, ok := agyWorkspacePath(uri); ok && dir != cwd {
				if source.Roots == nil {
					source.Roots = &protocol.WorkspaceRoots{}
				}
				source.Roots.AdditionalDirectories = append(source.Roots.AdditionalDirectories, dir)
			}
		}
		if !visit(source, preview) {
			break
		}
	}
	return rows.Err()
}

func (d *Driver) listAGY(ctx context.Context) ([]protocol.DiscoveredSession, error) {
	var sessions []protocol.DiscoveredSession
	err := d.withCatalog(ctx, func(client *stdio.Client) error {
		params := object{}
		seen := map[string]bool{}
		for {
			result, err := call(client, ctx, "session/list", params)
			if err != nil {
				return agyError(err)
			}
			rows, ok := result["sessions"].([]any)
			if !ok {
				return protocol.ErrConflict
			}
			for _, raw := range rows {
				item := stdio.Map(raw)
				id, cwd := stdio.Text(item["sessionId"]), stdio.Text(item["cwd"])
				if id == "" || !filepath.IsAbs(cwd) {
					continue
				}
				var updated int64
				if stamp, err := time.Parse(time.RFC3339Nano, stdio.Text(item["updatedAt"])); err == nil {
					updated = stamp.UnixMilli()
				}
				source := d.discovered(id, cwd, stdio.Text(item["title"]), "", updated, updated)
				for _, rawDir := range stdio.List(item["additionalDirectories"]) {
					if dir := stdio.Text(rawDir); filepath.IsAbs(dir) && dir != cwd {
						if source.Roots == nil {
							source.Roots = &protocol.WorkspaceRoots{}
						}
						source.Roots.AdditionalDirectories = append(source.Roots.AdditionalDirectories, dir)
					}
				}
				sessions = append(sessions, source)
			}
			cursor := stdio.Text(result["nextCursor"])
			if cursor == "" {
				return nil
			}
			if seen[cursor] {
				return protocol.ErrConflict
			}
			seen[cursor] = true
			params["cursor"] = cursor
		}
	})
	if err != nil {
		return nil, err
	}
	return sessions, nil
}

// Replay and fork use a private connection. Only accept source updates until
// the load reply so later notifications cannot change the captured history.
func (d *Driver) loadAGY(ctx context.Context, source protocol.HistorySource, visit func(object)) (*stdio.Client, object, error) {
	if d.archiveClosed.Load() {
		return nil, nil, context.Canceled
	}
	if source.ID == "" || source.NativeID == "" || !filepath.IsAbs(source.Cwd) {
		return nil, nil, protocol.ErrInvalid
	}
	var mu sync.Mutex
	receive := func(client *stdio.Client, frame object) {
		if id := frame["id"]; id != nil {
			_ = client.Send(object{"jsonrpc": "2.0", "id": id, "error": object{"code": -32601, "message": "Unsupported request"}})
			return
		}
		params := stdio.Map(frame["params"])
		if frame["method"] != "session/update" || params["sessionId"] != source.NativeID {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if visit != nil {
			visit(stdio.Map(params["update"]))
		}
	}
	client, reply, err := d.agyWorkspace(source.Cwd).spawnInitialized(ctx, receive)
	if err != nil {
		return nil, nil, err
	}
	caps := stdio.Map(stdio.Map(reply["agentCapabilities"])["sessionCapabilities"])
	params := object{"sessionId": source.NativeID, "cwd": source.Cwd, "mcpServers": []any{}}
	if source.Roots != nil {
		if stdio.Map(caps["additionalDirectories"]) == nil {
			client.Close()
			return nil, nil, protocol.ErrUnsupported
		}
		params["additionalDirectories"] = source.Roots.AdditionalDirectories
	}
	result, err := call(client, ctx, "session/load", params)
	mu.Lock()
	visit = nil
	mu.Unlock()
	if id := stdio.Text(result["sessionId"]); err == nil && id != "" && id != source.NativeID {
		err = protocol.ErrConflict
	}
	if err != nil {
		client.Close()
		return nil, nil, agyError(err)
	}
	if stdio.Map(caps["fork"]) == nil {
		return client, nil, nil
	}
	return client, params, nil
}

// session/load emits the transcript as normal session/update notifications.
// Prefer reading agy's local conversation SQLite directly; fall back to a
// private ACP connection when the local database is absent or unreadable.
func (d *Driver) replayAGY(ctx context.Context, source protocol.HistorySource) ([]object, error) {
	if d.archiveClosed.Load() {
		return nil, context.Canceled
	}
	if rows, ok, err := d.replayAGYLocal(ctx, source); ok {
		return rows, err
	}
	return d.replayAGYACP(ctx, source)
}

func (d *Driver) replayAGYACP(ctx context.Context, source protocol.HistorySource) ([]object, error) {
	if d.archiveClosed.Load() {
		return nil, context.Canceled
	}
	// agy does not attach a clock to replayed chunks. Zero marks an
	// unknown message time. Leave the turn duration unset.
	var rows []object
	var prompt string
	add := func(update object) {
		params := object{"sessionId": source.ID, "update": update, "_meta": object{"promptId": prompt}}
		row := object{"method": "session/update", "params": params}
		if update["sessionUpdate"] != "turn_completed" {
			row["timestamp"] = 0
		}
		rows = append(rows, row)
	}
	finish := func() {
		add(object{"sessionUpdate": "turn_completed", "stop_reason": "end_turn", "prompt_id": prompt})
	}
	turn := 0
	answered := false
	client, _, err := d.loadAGY(ctx, source, func(update object) {
		switch update["sessionUpdate"] {
		case "user_message_chunk":
			if answered {
				finish()
				prompt = ""
				answered = false
			}
			if prompt == "" {
				turn++
				prompt = fmt.Sprintf("agy-%d", turn)
				// agy stores /compact without an assistant reply. Keep it
				// separate from the next prompt on replay.
				answered = stdio.Map(update["content"])["text"] == "/compact"
			}
		case "tool_call", "tool_call_update":
			update["runtimeId"] = "agy"
			out := object{}
			if agyNormalizeEditDiffBlocks(update, out) {
				update["rawOutput"] = out
			}
			answered = true
		case "agent_message_chunk", "agent_thought_chunk":
			answered = true
		default:
			return
		}
		add(update)
	})
	if err != nil {
		return nil, err
	}
	client.Close()
	if answered {
		finish()
	}
	if uploadDir := d.agyUploadDir(source.NativeID); uploadDir != "" {
		if prompts := agyReadUploadPrompts(uploadDir); len(prompts) > 0 {
			rows = agyInjectUserImages(source.ID, rows, uploadDir, prompts)
		}
	}
	d.stampAGYThoughts(ctx, source.NativeID, rows)
	return d.replayAGYActivity(ctx, source, rows), nil
}

// agy clean accepts prefixes and flags. Only pass a complete native UUID
// verified against the CLI's own root conversation and primary workspace.
var agyConversationID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func (d *Driver) DeleteNative(ctx context.Context, source protocol.HistorySource) error {
	if d.Kind != "agy" {
		return protocol.ErrUnsupported
	}
	if !agyConversationID.MatchString(source.NativeID) || !filepath.IsAbs(source.Cwd) || source.ID == "" {
		return protocol.ErrInvalid
	}
	path, err := d.agySummaryPath()
	if err != nil {
		return err
	}
	db, err := archiveDB(path)
	if err != nil {
		return err
	}
	defer db.Close()
	lookup := func() (string, error) {
		var uri string
		err := db.QueryRowContext(ctx, `SELECT json_extract(workspace_uris, '$[0]') FROM conversation_summaries
            WHERE conversation_id = ? AND parent_conversation_id = '' AND nesting_depth = 0
            AND app_data_dir = 'antigravity-cli'`, source.NativeID).Scan(&uri)
		return uri, err
	}
	uri, err := lookup()
	if errors.Is(err, sql.ErrNoRows) {
		return os.ErrNotExist
	}
	if err != nil {
		return err
	}
	cwd, ok := agyWorkspacePath(uri)
	if !ok || !protocol.SameWorkspace(cwd, source.Cwd) {
		return protocol.ErrConflict
	}
	if _, err := stdio.RunCommand(ctx, d.Executable(), d.Env, filepath.Dir(path), "conversations", "clean", "-y", source.NativeID); err != nil {
		return err
	}
	_, err = lookup()
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return errors.New("agy 仍保留此会话，未完成删除")
}
