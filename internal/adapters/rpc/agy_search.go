package rpc

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

type agyIndexedRow struct {
	source    protocol.DiscoveredSession
	preview   string
	stepCount int
}

func (d *Driver) searchAGYIndex(ctx context.Context, path, query string, limit int) ([]protocol.HistoryMatch, error) {
	pattern, err := regexp.Compile("(?i)" + regexp.QuoteMeta(query))
	if err != nil {
		return nil, protocol.ErrInvalid
	}
	db, err := archiveDB(path)
	if err != nil {
		return nil, err
	}
	defer db.Close()

	rows, err := d.queryAGYRows(ctx, db, "")
	if err != nil {
		return nil, err
	}
	hasFTS := agyHasTable(ctx, db, "conversations_fts")
	ftsSteps := map[string]int{}
	ftsHits := map[string]string{}
	if hasFTS {
		ftsSteps = agyFTSStepCounts(ctx, db)
		ftsHits = agyFTSSnippets(ctx, db, query, pattern)
	}
	brain := filepath.Join(filepath.Dir(path), "brain")
	var hits []protocol.HistoryMatch
	for _, item := range rows {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		id := item.source.NativeID
		snippet := ""
		matched := false
		switch {
		case pattern.MatchString(item.source.Title):
			matched = true
			snippet = item.preview
		case pattern.MatchString(item.preview):
			matched = true
			snippet = agySnippet(item.preview, pattern)
		default:
			if s, ok := ftsHits[id]; ok {
				matched = true
				snippet = s
			}
		}
		if !matched && agyConversationID.MatchString(id) {
			// Scan live transcript when FTS is absent, unindexed, or lagging behind new steps.
			indexedSteps, indexed := ftsSteps[id]
			if !hasFTS || !indexed || indexedSteps < item.stepCount {
				if s, ok := agyTranscriptSearch(ctx, brain, id, pattern); ok {
					matched = true
					snippet = s
				}
			}
		}
		if !matched {
			continue
		}
		hits = append(hits, protocol.HistoryMatch{DiscoveredSession: item.source, Snippet: snippet})
		if len(hits) >= limit {
			break
		}
	}
	return hits, nil
}

func (d *Driver) queryAGYRows(ctx context.Context, db *sql.DB, onlyID string) ([]agyIndexedRow, error) {
	query := `SELECT conversation_id, workspace_uris, coalesce(title,''), coalesce(preview,''), step_count,
        coalesce(CAST(unixepoch(last_modified_time, 'subsec') * 1000 AS INTEGER),0) as modified
        FROM conversation_summaries
        WHERE step_count > 0 AND parent_conversation_id = '' AND nesting_depth = 0
        AND app_data_dir = 'antigravity-cli'`
	var args []any
	if onlyID != "" {
		query += ` AND conversation_id = ?`
		args = append(args, onlyID)
	}
	query += ` ORDER BY modified DESC, conversation_id`
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []agyIndexedRow
	for rows.Next() {
		var id, raw, title, preview string
		var stepCount int
		var modified int64
		if err := rows.Scan(&id, &raw, &title, &preview, &stepCount, &modified); err != nil {
			return nil, err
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
		out = append(out, agyIndexedRow{source: source, preview: preview, stepCount: stepCount})
	}
	return out, rows.Err()
}

func agyHasTable(ctx context.Context, db *sql.DB, name string) bool {
	var found int
	err := db.QueryRowContext(ctx, `SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?`, name).Scan(&found)
	return err == nil && found == 1
}

func agyFTSStepCounts(ctx context.Context, db *sql.DB) map[string]int {
	counts := map[string]int{}
	rows, err := db.QueryContext(ctx, `SELECT conversation_id, max(coalesce(step_count, 0)) FROM conversations_fts WHERE archived = 0 GROUP BY conversation_id`)
	if err != nil {
		return counts
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var steps int
		if rows.Scan(&id, &steps) == nil && id != "" {
			counts[id] = steps
		}
	}
	return counts
}

// Query conversations_fts with substr matching rather than FTS5 MATCH so CJK,
// punctuation, and partial identifiers all match accurately.
func agyFTSSnippets(ctx context.Context, db *sql.DB, query string, pattern *regexp.Regexp) map[string]string {
	hits := map[string]string{}
	needle := strings.ToLower(query)
	rows, err := db.QueryContext(ctx, `SELECT conversation_id, coalesce(user_body,''), coalesce(agent_body,'')
        FROM conversations_fts
        WHERE archived = 0 AND chunk_index >= 0
        AND (instr(lower(user_body), ?) > 0 OR instr(lower(agent_body), ?) > 0)
        ORDER BY chunk_index DESC`, needle, needle)
	if err != nil {
		return hits
	}
	defer rows.Close()
	for rows.Next() {
		if ctx.Err() != nil {
			break
		}
		var id, userBody, agentBody string
		if rows.Scan(&id, &userBody, &agentBody) != nil || id == "" {
			continue
		}
		if _, seen := hits[id]; seen {
			continue
		}
		if pattern.MatchString(userBody) {
			hits[id] = agySnippet(userBody, pattern)
		} else if pattern.MatchString(agentBody) {
			hits[id] = agySnippet(agentBody, pattern)
		}
	}
	return hits
}

func agyTranscriptSearch(ctx context.Context, brain, id string, pattern *regexp.Regexp) (string, bool) {
	root, err := os.OpenRoot(filepath.Join(brain, id, ".system_generated"))
	if err != nil {
		return "", false
	}
	defer root.Close()
	data, truncated, err := agyRead(root, "logs/transcript.jsonl", -8<<20)
	if err != nil || len(data) == 0 {
		return "", false
	}
	if truncated {
		if nl := bytes.IndexByte(data, '\n'); nl >= 0 {
			data = data[nl+1:]
		}
	}
	var last string
	found := false
	for line := range bytes.SplitSeq(data, []byte{'\n'}) {
		if ctx.Err() != nil {
			return "", false
		}
		if len(line) == 0 {
			continue
		}
		var entry struct {
			Type    string `json:"type"`
			Content string `json:"content"`
		}
		if json.Unmarshal(line, &entry) != nil {
			continue
		}
		text := ""
		switch entry.Type {
		case "USER_INPUT":
			text = agyCleanUserText(entry.Content)
		case "PLANNER_RESPONSE":
			text = entry.Content
		default:
			continue
		}
		if text != "" && pattern.MatchString(text) {
			last = agySnippet(text, pattern)
			found = true
		}
	}
	return last, found
}

func agyCleanUserText(raw string) string {
	if _, rest, ok := strings.Cut(raw, "<USER_REQUEST>"); ok {
		if inner, _, closed := strings.Cut(rest, "</USER_REQUEST>"); closed {
			return strings.TrimSpace(inner)
		}
	}
	text := raw
	for _, tag := range []string{"ADDITIONAL_METADATA", "USER_SETTINGS_CHANGE"} {
		open, closeTag := "<"+tag+">", "</"+tag+">"
		for {
			before, rest, ok := strings.Cut(text, open)
			if !ok {
				break
			}
			_, after, ok := strings.Cut(rest, closeTag)
			if !ok {
				text = before
				break
			}
			text = before + after
		}
	}
	return strings.TrimSpace(text)
}

func agySnippet(text string, pattern *regexp.Regexp) string {
	normalized := strings.Join(strings.Fields(text), " ")
	if normalized == "" {
		return ""
	}
	loc := pattern.FindStringIndex(normalized)
	if loc == nil {
		return protocol.PromptPreview(normalized, 160)
	}
	const radius = 80
	lo := max(0, loc[0]-radius)
	hi := min(len(normalized), loc[1]+radius)
	for lo < loc[0] && !utf8.RuneStart(normalized[lo]) {
		lo++
	}
	for hi < len(normalized) && !utf8.RuneStart(normalized[hi]) {
		hi++
	}
	snippet := normalized[lo:hi]
	if lo > 0 {
		snippet = "…" + snippet
	}
	if hi < len(normalized) {
		snippet += "…"
	}
	return snippet
}
