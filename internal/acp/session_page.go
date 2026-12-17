package acp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// Compatible with the Build boundary in Grok's unified_list/cursor.rs.
type sessionCursor struct {
	Boundary struct {
		Updated time.Time `json:"updated_at"`
		Kind    string    `json:"kind"`
		ID      string    `json:"session_id"`
	} `json:"boundary"`
	Drained bool `json:"conv_page_drained"`
}

func decodeSessionCursor(token string) sessionCursor {
	var cursor sessionCursor
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || json.Unmarshal(raw, &cursor) != nil || cursor.Boundary.Kind != "build" || cursor.Boundary.ID == "" {
		return sessionCursor{}
	}
	return cursor
}

func (s localSummary) cursor() string {
	var cursor sessionCursor
	cursor.Boundary.Updated = s.active
	cursor.Boundary.Kind = "build"
	cursor.Boundary.ID = s.id
	raw, _ := json.Marshal(cursor)
	return base64.RawURLEncoding.EncodeToString(raw)
}

func (s localSummary) matches(cwd, canonical, query string) bool {
	if !filepath.IsAbs(s.cwd) || cwd != "" && normCwd(s.cwd) != cwd && normCwd(s.cwd) != canonical {
		return false
	}
	if s.empty() && s.kind != "fork" && s.kind != "worktree" && fieldText(s.data, "worktree_label") == "" {
		return false
	}
	return query == "" || strings.Contains(strings.ToLower(s.id), query) ||
		strings.Contains(strings.ToLower(s.title), query) ||
		strings.Contains(strings.ToLower(fieldText(s.data, "session_summary")), query)
}

// kind is fixed to Build and cwd is scoped separately by the ACP request.
var buildFacetFields = map[string]string{
	"branch":          "head_branch",
	"worktree":        "worktree_label",
	"gitRoot":         "git_root_dir",
	"sourceWorkspace": "source_workspace_dir",
}

func (s localSummary) facets() map[string]string {
	facets := map[string]string{"kind": "build", "cwd": s.cwd}
	for key, field := range buildFacetFields {
		if value := fieldText(s.data, field); value != "" {
			facets[key] = value
		}
	}
	if root := facets["gitRoot"]; root != "" && root != "/" {
		facets["repo"] = filepath.Base(root)
	}
	return facets
}

func matchFacets(facets map[string]string, filters map[string]any) bool {
	for key, filter := range filters {
		if key != "repo" && buildFacetFields[key] == "" {
			continue
		}
		allowed, ok := filter.([]any)
		if !ok {
			allowed = []any{filter}
		}
		if len(allowed) > 0 && (facets[key] == "" || !slices.Contains(allowed, any(facets[key]))) {
			return false
		}
	}
	return true
}

type facetCounts map[string]map[string]int

func (counts facetCounts) meta() map[string]any {
	keys := make([]any, 0, len(counts))
	for _, key := range slices.Sorted(maps.Keys(counts)) {
		values := make([]any, 0, len(counts[key]))
		for _, value := range slices.Sorted(maps.Keys(counts[key])) {
			values = append(values, map[string]any{"value": value, "count": counts[key][value]})
		}
		keys = append(keys, map[string]any{"key": key, "values": values})
	}
	return map[string]any{
		"x.ai/facets":  map[string]any{"scope": "window", "keys": keys},
		"x.ai/partial": map[string]any{"conversations": false},
	}
}

func (b *Bridge) sessionPage(ctx context.Context, opt ListSessionsOpts) ([]any, string, map[string]any, error) {
	summaries, err := b.localSummaries(ctx, "", nil)
	if err != nil {
		return nil, "", nil, err
	}
	limit, ok := asInt(opt.Meta["x.ai/limit"])
	if !ok || limit < 0 {
		limit = 30
	}
	query := strings.ToLower(fieldText(opt.Meta, "x.ai/query"))
	filters, _ := opt.Meta["x.ai/facetFilters"].(map[string]any)
	cwd := normCwd(opt.Cwd)
	var canonical string
	if cwd != "" {
		canonical, _ = filepath.EvalSymlinks(cwd)
	}
	boundary := decodeSessionCursor(opt.Cursor).Boundary
	rows := []any{}
	counts := facetCounts{}
	var last localSummary
	for _, s := range summaries {
		if boundary.ID != "" && (s.active.After(boundary.Updated) || s.active.Equal(boundary.Updated) && s.id <= boundary.ID) {
			continue
		}
		if !s.matches(cwd, canonical, query) {
			continue
		}
		facets := s.facets()
		if !matchFacets(facets, filters) {
			continue
		}
		if int64(len(rows)) == limit {
			if limit == 0 {
				break
			}
			return rows, last.cursor(), counts.meta(), nil
		}
		for key, value := range facets {
			if counts[key] == nil {
				counts[key] = map[string]int{}
			}
			counts[key][value]++
		}
		row := map[string]any{
			kSessionID: s.id,
			"cwd":      s.cwd,
			kUpdatedAt: s.active.Format(time.RFC3339Nano),
			kMeta:      map[string]any{"x.ai/session": map[string]any{"kind": "build", "facets": facets}},
		}
		if s.title != "" {
			row[kTitle] = s.title
		}
		rows = append(rows, row)
		last = s
	}
	return rows, "", counts.meta(), nil
}
