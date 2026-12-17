package acp

import (
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func writeCatalogSummary(t *testing.T, home, cwd, id string, fields map[string]any) string {
	t.Helper()
	dir := filepath.Dir(writeSessionFile(t, home, cwd, id, nil))
	data := map[string]any{"info": map[string]any{"id": id, "cwd": cwd}, "session_summary": id, "updated_at": "2026-12-01T00:00:00Z"}
	maps.Copy(data, fields)
	raw, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "summary.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLocalSessionPage(t *testing.T) {
	home := t.TempDir()
	b := NewBridge(GrokConfig{GrokHome: home, LastSessionFile: filepath.Join(home, "last")})
	ctx := t.Context()
	if rows, _, _, err := b.ListSessions(ctx); err != nil || len(rows) != 0 {
		t.Fatalf("missing root: %v %v", rows, err)
	}
	writeCatalogSummary(t, home, "/ws", "a", map[string]any{"session_summary": "find me", "generated_title": "  A title ", "head_branch": "main", "git_root_dir": "/src/project"})
	writeCatalogSummary(t, home, "/ws", "b", nil)
	writeCatalogSummary(t, home, "/ws", "z", map[string]any{"last_active_at": "2026-12-01T00:00:00.1Z"})
	writeCatalogSummary(t, home, "/ws", "draft", map[string]any{"session_summary": " "})
	writeCatalogSummary(t, home, "/ws", "tree", map[string]any{"session_summary": "", "session_kind": "worktree"})
	writeCatalogSummary(t, home, "/ws2", "x", nil)
	opts := ListSessionsOpts{Cwd: "/ws/", Cursor: "invalid", Meta: map[string]any{"x.ai/limit": 2}}
	rows, cursor, meta, err := b.ListSessions(ctx, opts)
	if err != nil || len(rows) != 2 || rows[0].(map[string]any)[kSessionID] != "z" || rows[1].(map[string]any)[kTitle] != "A title" || cursor == "" || meta["x.ai/facets"] == nil {
		t.Fatalf("page 1: %v %q %v %v", rows, cursor, meta, err)
	}
	// Pagination uses the time/id boundary even after a new session is added.
	writeCatalogSummary(t, home, "/ws", "new", map[string]any{"updated_at": "2026-12-05T00:00:00Z"})
	opts.Cursor = cursor
	rows, cursor, _, err = b.ListSessions(ctx, opts)
	if err != nil || len(rows) != 2 || rows[0].(map[string]any)[kSessionID] != "b" || rows[1].(map[string]any)[kSessionID] != "tree" || cursor != "" {
		t.Fatalf("page 2: %v %q %v", rows, cursor, err)
	}
	opts = ListSessionsOpts{Meta: map[string]any{"x.ai/query": "FIND", "x.ai/facetFilters": map[string]any{"repo": "project", "branch": []any{"main"}}}}
	rows, _, _, err = b.ListSessions(ctx, opts)
	if err != nil || len(rows) != 1 || rows[0].(map[string]any)[kTitle] != "A title" {
		t.Fatalf("search: %v %v", rows, err)
	}
	opts.Meta["x.ai/facetFilters"] = map[string]any{"branch": "other"}
	if rows, _, _, err = b.ListSessions(ctx, opts); err != nil || len(rows) != 0 {
		t.Fatalf("branch: %v %v", rows, err)
	}
}

func TestLocalWorkspaceSummaries(t *testing.T) {
	home := t.TempDir()
	t.Setenv("GROK_HOME", t.TempDir())
	b := NewBridge(GrokConfig{SpawnEnv: []string{"GROK_HOME=" + home}, LastSessionFile: filepath.Join(home, "last")})
	ctx := t.Context()
	for id, fields := range map[string]map[string]any{
		"hidden": {"hidden": true}, "child": {"session_kind": "subagent:tool"}, ".tmp": nil,
		"visible": {"session_kind": "subagent", "hidden": false, "generated_title": "  renamed  ", "last_active_at": "2026-12-10T00:00:00Z"},
		"draft":   {"session_summary": ""}, "fork": {"session_summary": "", "parent_session_id": "original"},
		"one": {"session_kind": "headless"}, "dup": nil,
	} {
		writeCatalogSummary(t, home, "/ws", id, fields)
	}
	writeCatalogSummary(t, home, "/wt", "dup", nil)
	writeCatalogSummary(t, home, "/wt", "tree", map[string]any{"session_kind": "worktree", "source_workspace_dir": "/ws"})
	broken := writeCatalogSummary(t, home, "/ws", "broken", nil)
	if err := os.WriteFile(broken, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	ids := func(rows []any) []string {
		var ids []string
		for _, row := range rows {
			ids = append(ids, row.(map[string]any)["info"].(map[string]any)["id"].(string))
		}
		return ids
	}
	all, err := b.WorkspaceSummaries(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	groups := all.(map[string]any)["all_sessions"].(map[string]any)
	if len(groups) != 2 || !slices.Equal(ids(groups["/wt"].([]any)), []string{"tree"}) {
		t.Fatalf("groups %v", groups)
	}
	scoped, err := b.SessionSummaries(ctx, "/ws")
	want := []string{"visible", "draft", "fork", "one"}
	if err != nil || !slices.Equal(ids(scoped), want) || !slices.Equal(ids(groups["/ws"].([]any)), want) || scoped[0].(map[string]any)["session_summary"] != "renamed" {
		t.Fatalf("scoped %v %v", scoped, err)
	}
	limit := 100
	recent, err := b.WorkspaceSummaries(ctx, &limit)
	if err != nil || !slices.Equal(ids(recent.([]any)), []string{"visible", "fork", "tree"}) {
		t.Fatalf("recent %v %v", recent, err)
	}
	path := writeCatalogSummary(t, home, "/ws", "latest-file", nil)
	future := time.Now().Add(time.Minute)
	if err := os.Chtimes(path, future, future); err != nil {
		t.Fatal(err)
	}
	limit = 1
	recent, err = b.WorkspaceSummaries(ctx, &limit)
	if err != nil || !slices.Equal(ids(recent.([]any)), []string{"latest-file"}) {
		t.Fatalf("recent limit %v %v", recent, err)
	}
}
