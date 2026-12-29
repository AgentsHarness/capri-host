package acp

import (
	"cmp"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

type summaryFile struct {
	dir      string
	modified time.Time
}

// Grok's relocation view discards ambiguous IDs across all workspace buckets,
// even for a query scoped to one cwd. Bucket names can also be long-path slugs.
func (b *Bridge) summaryFiles(ctx context.Context) ([]summaryFile, error) {
	root := filepath.Join(b.grokHome(), "sessions")
	buckets, err := os.ReadDir(root)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var files []summaryFile
	seen := make(map[string]int)
	for _, bucket := range buckets {
		if !bucket.IsDir() {
			continue
		}
		parent := filepath.Join(root, bucket.Name())
		entries, err := os.ReadDir(parent)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			id := entry.Name()
			if !entry.IsDir() || strings.HasPrefix(id, ".") || !safeSessionID(id) {
				continue
			}
			dir := filepath.Join(parent, id)
			info, err := os.Lstat(filepath.Join(dir, "summary.json"))
			if err != nil || !info.Mode().IsRegular() {
				continue
			}
			if prior, ok := seen[id]; ok {
				files[prior].dir = ""
				continue
			}
			seen[id] = len(files)
			files = append(files, summaryFile{dir, info.ModTime()})
		}
	}
	return slices.DeleteFunc(files, func(f summaryFile) bool { return f.dir == "" }), nil
}

type localSummary struct {
	id, cwd, kind, title string
	active               time.Time
	data                 map[string]any
}

func readSummary(dir string) (localSummary, bool) {
	raw, err := readSessionFile(dir, "summary.json")
	var data map[string]any
	if err != nil || json.Unmarshal(raw, &data) != nil {
		return localSummary{}, false
	}
	info, _ := data["info"].(map[string]any)
	id, cwd := fieldText(info, "id"), protocol.NormalizePath(fieldText(info, "cwd"))
	kind := fieldText(data, "session_kind")
	hidden, explicit := data["hidden"].(bool)
	if id != filepath.Base(dir) || cwd == "" || hidden || (!explicit && strings.HasPrefix(kind, "subagent")) {
		return localSummary{}, false
	}
	if info != nil {
		info["cwd"] = cwd
	}
	active, err := time.Parse(time.RFC3339Nano, fieldText(data, "last_active_at", "updated_at"))
	if err != nil {
		return localSummary{}, false
	}
	title := strings.TrimSpace(fieldText(data, "generated_title"))
	if title == "" {
		title = fieldText(data, "session_summary")
	}
	return localSummary{id, cwd, kind, title, active, data}, true
}

// Resolve only a visible, unambiguous native record, including relocated
// histories whose on-disk bucket may differ from the current workspace.
func (b *Bridge) visibleSummaryCwd(ctx context.Context, id string) (string, error) {
	files, err := b.summaryFiles(ctx)
	if err != nil {
		return "", err
	}
	for _, file := range files {
		if filepath.Base(file.dir) == id {
			if summary, ok := readSummary(file.dir); ok {
				return summary.cwd, nil
			}
			break
		}
	}
	return "", protocol.ErrNotFound
}

func (s localSummary) empty() bool {
	return toInt64(s.data["num_messages"]) == 0 && strings.TrimSpace(s.title) == ""
}

func (s localSummary) recent() bool {
	fork := s.kind == "fork" || fieldText(s.data, "parent_session_id") != "" || s.data["forked_at"] != nil
	return s.kind != "headless" && (fork || !s.empty())
}

// The recent endpoint bounds disk reads by mtime, then orders the selected
// summaries by activity. Full workspace history also includes drafts and -p.
func (b *Bridge) localSummaries(ctx context.Context, cwd string, recent *int) ([]localSummary, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	files, err := b.summaryFiles(ctx)
	if err != nil {
		return nil, err
	}
	if cwd != "" {
		parent := sessionsCwdDir(b.grokHome(), cwd)
		files = slices.DeleteFunc(files, func(file summaryFile) bool { return filepath.Dir(file.dir) != parent })
	}
	limit := len(files)
	if recent != nil {
		limit = min(limit, max(0, *recent), 10000)
		slices.SortStableFunc(files, func(a, b summaryFile) int { return b.modified.Compare(a.modified) })
		files = files[:min(len(files), 8*limit)]
	}
	rows := make([]localSummary, 0, limit)
	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s, ok := readSummary(file.dir)
		if !ok || (recent != nil && !s.recent()) {
			continue
		}
		rows = append(rows, s)
		if len(rows) == limit {
			break
		}
	}
	slices.SortFunc(rows, func(a, b localSummary) int {
		return cmp.Or(b.active.Compare(a.active), cmp.Compare(a.id, b.id))
	})
	return rows, nil
}

// Keep the native summary (including model, effort and last-turn metadata).
// Grok substitutes the display title only in the returned copy.
func (s localSummary) display() map[string]any {
	s.data["session_summary"] = s.title
	return s.data
}

func (b *Bridge) SessionSummaries(ctx context.Context, cwd string) ([]any, error) {
	rows, err := b.localSummaries(ctx, cwd, nil)
	if err != nil {
		return nil, err
	}
	items := []any{}
	for _, s := range rows {
		items = append(items, s.display())
	}
	return items, nil
}

func (b *Bridge) WorkspaceSummaries(ctx context.Context, limit *int) (any, error) {
	rows, err := b.localSummaries(ctx, "", limit)
	if err != nil {
		return nil, err
	}
	if limit != nil {
		items := make([]any, 0, len(rows))
		for _, s := range rows {
			items = append(items, s.display())
		}
		return items, nil
	}
	groups := map[string]any{}
	groupKeys := map[string]string{}
	for _, s := range rows {
		norm := protocol.NormalizePath(s.cwd)
		key := protocol.WorkspaceKey(norm)
		target, ok := groupKeys[key]
		if !ok {
			target = norm
			groupKeys[key] = target
		}
		group, _ := groups[target].([]any)
		groups[target] = append(group, s.display())
	}
	return map[string]any{"all_sessions": groups}, nil
}

// FleetView needs live actors only while the agent is running. A dormant
// roster uses the same 200 recent summaries as Grok's build_roster.
func (b *Bridge) RosterList(ctx context.Context) (any, error) {
	b.mu.Lock()
	if b.bootOK && b.stopping == nil {
		b.processUsers++
		b.mu.Unlock()
		defer func() {
			b.mu.Lock()
			b.processUsers--
			b.mu.Unlock()
		}()
		return b.requestRaw(ctx, "_x.ai/sessions/list", map[string]any{}, time.Minute)
	}
	b.mu.Unlock()
	limit := 200
	rows, err := b.localSummaries(ctx, "", &limit)
	if err != nil {
		return nil, err
	}
	items := make([]any, 0, len(rows))
	for _, s := range rows {
		row := map[string]any{
			kSessionID: s.id, "cwd": s.cwd, kTitle: nil, "modelId": s.data["current_model_id"],
			"isWorktree": s.kind == "worktree" || s.data["source_workspace_dir"] != nil,
			"activity":   "dormant", "resident": false, "yolo": false,
			"lastChangeUnixMs": s.active.UnixMilli(), "origin": map[string]any{"kind": "local"},
		}
		if title := strings.TrimSpace(s.title); title != "" {
			row[kTitle] = title
		}
		if effort := s.data["reasoning_effort"]; effort != nil {
			row["reasoningEffort"] = effort
		}
		if summary := s.data["last_turn_summary"]; summary != nil {
			row["lastTurnSummary"] = summary
		}
		items = append(items, row)
	}
	return map[string]any{"result": map[string]any{"sessions": items}}, nil
}
