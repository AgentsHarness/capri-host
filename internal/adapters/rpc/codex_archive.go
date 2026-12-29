package rpc

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/BurntSushi/toml"
)

// Codex can keep the SQLite indexes outside CODEX_HOME. Rollouts always
// belong to the original home, even when the databases are relocated.
func (driver *Driver) codexDBHome(home string) string {
	if dir := driver.env("CODEX_SQLITE_HOME"); filepath.IsAbs(dir) {
		return dir
	}
	var cfg struct {
		SQLiteHome string `toml:"sqlite_home"`
	}
	if _, err := toml.DecodeFile(filepath.Join(home, "config.toml"), &cfg); err == nil && filepath.IsAbs(cfg.SQLiteHome) {
		return cfg.SQLiteHome
	}
	return home
}

type codexThread struct {
	id, cwd, path, name, preview string
	created, updated             int64
}

// Build a projection from known column names only. Older state_5 databases
// predate name, preview, millisecond timestamps and attached threads.
func codexThreads(ctx context.Context, home, dir, id string) ([]codexThread, error) {
	db, err := archiveDB(filepath.Join(dir, "state_5.sqlite"))
	if os.IsNotExist(err) {
		return codexFiles(ctx, home, id)
	}
	if err != nil {
		return nil, err
	}
	defer db.Close()
	schema, err := db.QueryContext(ctx, "SELECT * FROM threads LIMIT 0")
	if err != nil {
		return nil, err
	}
	cols, err := schema.Columns()
	schema.Close()
	if err != nil {
		return nil, err
	}
	has := map[string]bool{}
	for _, col := range cols {
		has[col] = true
	}
	name, preview := "title", "first_user_message"
	if has["name"] {
		name = "name"
	}
	if has["preview"] {
		preview = "preview"
	} else if !has[preview] {
		preview = "title"
	}
	created, updated := "created_at*1000", "updated_at*1000"
	if has["created_at_ms"] && has["updated_at_ms"] {
		created = "coalesce(created_at_ms,created_at*1000)"
		updated = "coalesce(updated_at_ms,updated_at*1000)"
	}
	query := "SELECT id,cwd,rollout_path,coalesce(" + name + ",''),coalesce(" + preview + ",'')," + created + "," + updated +
		" FROM threads WHERE archived=0 AND source IN ('cli','vscode','appServer','app_server','exec')"
	if id == "" && has["preview"] {
		query += " AND preview <> ''"
	}
	if has["attached_thread_parent_id"] {
		query += " AND attached_thread_parent_id IS NULL"
	}
	var args []any
	if id != "" {
		query += " AND id=?"
		args = append(args, id)
	}
	rows, err := db.QueryContext(ctx, query+" ORDER BY 7 DESC, id DESC", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []codexThread
	for rows.Next() {
		var t codexThread
		if err := rows.Scan(&t.id, &t.cwd, &t.path, &t.name, &t.preview, &t.created, &t.updated); err != nil {
			return nil, err
		}
		t.cwd = protocol.NormalizePath(t.cwd)
		if t.path != "" {
			t.path = protocol.NormalizePath(t.path)
		}
		if t.id != "" && filepath.IsAbs(t.cwd) {
			result = append(result, t)
		}
	}
	return result, rows.Err()
}

func (driver *Driver) codexSessions(ctx context.Context, home string) ([]protocol.DiscoveredSession, error) {
	threads, err := codexThreads(ctx, home, driver.codexDBHome(home), "")
	if err != nil {
		return nil, err
	}
	result := make([]protocol.DiscoveredSession, 0, len(threads))
	for _, t := range threads {
		row := driver.discovered(t.id, t.cwd, t.name, t.preview, t.created, t.updated)
		if row.Title != "" {
			result = append(result, row)
		}
	}
	return result, nil
}

// The history database contains the app-server's materialized ThreadItems,
// including edits, rollbacks and stable turn IDs. A single ordered query keeps
// both sides of the join on the same snapshot while another app is writing.
func codexProjectedTurns(ctx context.Context, dir string, thread codexThread) ([]object, error) {
	db, err := archiveDB(filepath.Join(dir, "thread_history_1.sqlite"))
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer db.Close()
	// Both projection tables key thread_id by rollout. After a revert the
	// original thread ID still points to turns from before the revert.
	projectionID := thread.id
	if owner, rollout := codexRolloutIDs(filepath.Base(thread.path)); owner == thread.id {
		projectionID = rollout
	}
	// A running CLI may have appended complete records since the last
	// projection. Compressed files use uncompressed offsets, so only compare
	// lengths when the original JSONL is present.
	if info, err := os.Lstat(thread.path); err == nil && info.Mode().IsRegular() {
		var offset int64
		err = db.QueryRowContext(ctx, "SELECT next_rollout_byte_offset FROM thread_history_projection_state WHERE thread_id=?", projectionID).Scan(&offset)
		if err == nil && offset != info.Size() {
			return nil, nil
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) && !strings.Contains(err.Error(), "no such table") {
			return nil, err
		}
	}
	rows, err := db.QueryContext(ctx, `SELECT t.turn_id,t.status,t.error_json,t.started_at,t.completed_at,t.duration_ms,
        i.item_json,i.started_at_ms,i.completed_at_ms
        FROM thread_turns t LEFT JOIN thread_items i USING(thread_id,turn_id)
        WHERE t.thread_id=? ORDER BY t.rollout_ordinal,i.rollout_ordinal`, projectionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var turns []object
	var turn object
	for rows.Next() {
		var key, status string
		var failure, item []byte
		var start, end, duration, itemStart, itemEnd sql.NullInt64
		if err := rows.Scan(&key, &status, &failure, &start, &end, &duration, &item, &itemStart, &itemEnd); err != nil {
			return nil, err
		}
		if turn == nil || turn["id"] != key {
			if status == "inProgress" {
				status = "interrupted"
			}
			turn = object{"id": key, "status": status, "items": []any{}}
			if start.Valid {
				turn["startedAt"] = float64(start.Int64)
			}
			if end.Valid {
				turn["completedAt"] = float64(end.Int64)
			}
			if duration.Valid {
				turn["durationMs"] = float64(duration.Int64)
			}
			if len(failure) > 0 {
				var detail object
				if json.Unmarshal(failure, &detail) == nil {
					turn["error"] = detail
				}
			}
			turns = append(turns, turn)
		}
		if len(item) == 0 {
			continue
		}
		var value object
		if err := json.Unmarshal(item, &value); err != nil || value == nil {
			return nil, protocol.ErrConflict
		}
		if itemStart.Valid {
			value["startedAtMs"] = float64(itemStart.Int64)
		}
		if itemEnd.Valid {
			value["completedAtMs"] = float64(itemEnd.Int64)
		}
		turn["items"] = append(turn["items"].([]any), value)
	}
	return turns, rows.Err()
}

func (driver *Driver) replayCodex(ctx context.Context, home string, replay *archiveReplay) error {
	dir := driver.codexDBHome(home)
	source := replay.source
	threads, err := codexThreads(ctx, home, dir, source.NativeID)
	if err != nil {
		return err
	}
	if len(threads) != 1 || !protocol.SameWorkspace(threads[0].cwd, source.Cwd) {
		return protocol.ErrConflict
	}
	t := threads[0]
	thread := object{"id": t.id, "cwd": t.cwd, "path": t.path, "archiveHome": home}
	turns, err := codexProjectedTurns(ctx, dir, t)
	if err != nil && !strings.Contains(err.Error(), "no such column") && !strings.Contains(err.Error(), "no such table") {
		return err
	}
	header, headerErr := codexHeader(thread)
	if errors.Is(headerErr, protocol.ErrConflict) || headerErr == nil && !protocol.SameWorkspace(header.Payload.Cwd, t.cwd) {
		return protocol.ErrConflict
	}
	inherited, err := header.Payload.Base.prefix(ctx, home, 0)
	if err != nil {
		return err
	}
	if len(turns) == 0 {
		if headerErr != nil {
			return headerErr
		}
		turns, err = codexRolloutTurns(ctx, thread, inherited)
		if err != nil {
			return err
		}
	} else if len(inherited) > 0 && inherited[0]["id"] != turns[0]["id"] {
		turns = append(inherited, turns...)
	}
	codexArchiveUsage(ctx, thread, turns)
	replay.childResults = sync.OnceValue(func() map[string]codexArchivedChild {
		return codexArchivedChildren(ctx, dir, t.id)
	})
	replay.codexEvents(turns, t.created)
	return ctx.Err()
}

type codexArchivedChild struct {
	codexChildFinish
	name  string
	ended int64
}

func codexArchivedChildren(ctx context.Context, dir, parent string) map[string]codexArchivedChild {
	state, err := archiveDB(filepath.Join(dir, "state_5.sqlite"))
	if err != nil {
		return nil
	}
	defer state.Close()
	rows, err := state.QueryContext(ctx, `SELECT child_thread_id,coalesce(agent_nickname,'')
        FROM thread_spawn_edges JOIN threads ON threads.id=child_thread_id
        WHERE parent_thread_id=? AND child_thread_id<>parent_thread_id`, parent)
	if err != nil {
		return nil
	}
	defer rows.Close()
	history, err := archiveDB(filepath.Join(dir, "thread_history_1.sqlite"))
	if err != nil {
		return nil
	}
	defer history.Close()
	latest, err := history.PrepareContext(ctx, `SELECT t.turn_id,t.status,t.completed_at*1000,i.item_json
        FROM thread_turns t LEFT JOIN thread_items i ON i.thread_id=t.thread_id
        AND i.turn_id=t.turn_id AND i.item_id=t.final_agent_item_id
        WHERE t.thread_id=? ORDER BY t.rollout_ordinal DESC LIMIT 1`)
	if err != nil {
		return nil
	}
	defer latest.Close()
	results := make(map[string]codexArchivedChild)
	for rows.Next() {
		var id, turnID, status string
		var child codexArchivedChild
		if rows.Scan(&id, &child.name) != nil {
			return nil
		}
		var raw []byte
		err = latest.QueryRowContext(ctx, id).Scan(&turnID, &status, &child.ended, &raw)
		var item object
		if err != nil || len(raw) > 0 && json.Unmarshal(raw, &item) != nil {
			continue
		}
		child.codexChildFinish = codexChildResult(object{"id": turnID, "status": status, "items": []any{item}})
		if child.status != "" {
			results[id] = child
		}
	}
	return results
}
