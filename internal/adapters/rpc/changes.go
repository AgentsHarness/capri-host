package rpc

import (
	"cmp"
	"context"
	"encoding/json"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/timeline"
)

func (driver *Driver) sessionChanges(ctx context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	switch driver.Kind {
	case "dsh":
		return driver.dshSessionChanges(ctx, src)
	case "codex":
		return driver.codexSessionChanges(ctx, src)
	case "agy":
		return driver.agySessionChanges(ctx, src)
	default:
		return nil, protocol.ErrUnsupported
	}
}

func (driver *Driver) dshSessionChanges(ctx context.Context, src protocol.HistorySource) (any, error) {
	if p, err := driver.attachedPeer(src); err == nil && p != nil {
		if result, err := call(p.client, ctx, "_capri/catalog/changes", object{"sessionId": p.id}); err == nil {
			if items := stdio.Map(result["items"]); items != nil {
				if files := stdio.List(items["files"]); len(files) > 0 {
					return object{"files": files}, nil
				}
			}
		}
	}
	rows, err := driver.Replay(ctx, src)
	if err != nil {
		return object{"files": []timeline.SessionDiffFile{}}, nil
	}
	acc := timeline.NewSessionDiffAccumulator(src.Cwd)
	acc.CollectFromReplay(rows)
	return object{"files": acc.Files()}, nil
}

func (driver *Driver) codexSessionChanges(ctx context.Context, src protocol.HistorySource) (any, error) {
	acc := timeline.NewSessionDiffAccumulator(src.Cwd)
	if rows, err := driver.Replay(ctx, src); err == nil {
		acc.CollectFromReplay(rows)
	}
	if p, err := driver.attachedPeer(src); err == nil && p != nil {
		p.mu.Lock()
		liveDiff := p.codex.turnDiff
		activeTurn := p.turn != ""
		p.mu.Unlock()
		if liveDiff != "" && (activeTurn || len(acc.Files()) == 0) {
			acc.AddMultiFilePatch(liveDiff)
		}
	}
	return object{"files": acc.Files()}, nil
}

func (driver *Driver) agySessionChanges(ctx context.Context, src protocol.HistorySource) (any, error) {
	rows, ok, err := driver.replayAGYLocal(ctx, src)
	if !ok || err != nil {
		return object{"files": []timeline.SessionDiffFile{}}, nil
	}
	return object{"files": collectAGYChanges(src.Cwd, rows)}, nil
}

func resolveAGYRealPath(p string) string {
	clean := filepath.Clean(p)
	if resolved, err := filepath.EvalSymlinks(clean); err == nil {
		return filepath.Clean(resolved)
	}
	dir := clean
	var tail []string
	for {
		parent := filepath.Dir(dir)
		if parent == dir {
			return clean
		}
		tail = append(tail, filepath.Base(dir))
		dir = parent
		if resolved, err := filepath.EvalSymlinks(dir); err == nil {
			for i := len(tail) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, tail[i])
			}
			return filepath.Clean(resolved)
		}
	}
}

func collectAGYChanges(cwd string, rows []object) []timeline.SessionDiffFile {
	cleanCwd := ""
	realCwd := ""
	if cwd != "" {
		cleanCwd = filepath.Clean(cwd)
		realCwd = resolveAGYRealPath(cleanCwd)
	}
	normPath := func(raw string) string {
		p := strings.TrimSpace(raw)
		if p == "" || p == "/dev/null" {
			return p
		}
		if realCwd != "" && filepath.IsAbs(p) {
			clean := filepath.Clean(p)
			if rel, err := filepath.Rel(cleanCwd, clean); err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				return clean
			}
			realP := resolveAGYRealPath(clean)
			if rel, err := filepath.Rel(realCwd, realP); err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				return filepath.Join(cleanCwd, rel)
			}
		}
		return p
	}
	rewritePatch := func(patch string) string {
		if realCwd == "" {
			return patch
		}
		lines := strings.Split(patch, "\n")
		for i, line := range lines {
			for _, prefix := range []string{"--- ", "+++ "} {
				if rest, ok := strings.CutPrefix(line, prefix); ok {
					pathPart, suffix, hasTab := strings.Cut(rest, "\t")
					trimmed := strings.TrimSpace(pathPart)
					if trimmed == "" || trimmed == "/dev/null" {
						continue
					}
					abPrefix := ""
					if strings.HasPrefix(trimmed, "a/") || strings.HasPrefix(trimmed, "b/") {
						abPrefix = trimmed[:2]
						trimmed = trimmed[2:]
					}
					if normalized := normPath(trimmed); normalized != trimmed {
						rewritten := prefix + abPrefix + filepath.ToSlash(normalized)
						if hasTab {
							rewritten += "\t" + suffix
						}
						lines[i] = rewritten
					}
				}
			}
		}
		return strings.Join(lines, "\n")
	}

	type callMeta struct {
		name     string
		kind     string
		format   string
		path     string
		rawInput map[string]any
	}
	calls := make(map[string]callMeta)
	acc := timeline.NewSessionDiffAccumulator(cwd)
	for _, row := range rows {
		params := stdio.Map(row["params"])
		up := stdio.Map(params["update"])
		if up == nil {
			continue
		}
		eventKind := stdio.Text(up["sessionUpdate"])
		if eventKind != "tool_call" && eventKind != "tool_call_update" {
			continue
		}
		id := stdio.Text(up["toolCallId"])
		meta := calls[id]
		if eventKind == "tool_call" {
			meta = callMeta{
				name:   stdio.Text(up["name"]),
				kind:   stdio.Text(up["kind"]),
				format: stdio.Text(up["toolFormat"]),
				path:   agyFirstLocationPath(up),
			}
			if ri := stdio.Map(up["rawInput"]); ri != nil {
				meta.rawInput = ri
				if meta.path == "" {
					meta.path = cmp.Or(stdio.Text(ri["Path"]), stdio.Text(ri["file_path"]), stdio.Text(ri["filePath"]), stdio.Text(ri["path"]))
				}
			}
			if id != "" {
				calls[id] = meta
			}
		}
		// Local AGY replay emits completed edits directly on "tool_call" rows
		// rather than a separate "tool_call_update", so collect on both kinds
		// whenever the status is completed.
		if !strings.EqualFold(strings.TrimSpace(stdio.Text(up["status"])), "completed") {
			continue
		}
		format := cmp.Or(stdio.Text(up["toolFormat"]), meta.format)
		if format == "patch.v1" {
			if text := agyExtractTextBlocks(up["content"]); text != "" {
				acc.AddMultiFilePatch(rewritePatch(text))
				continue
			}
		}
		if agyAddStructuredDiffs(acc, up["content"], normPath) {
			continue
		}
		name := strings.ToLower(strings.TrimSpace(cmp.Or(stdio.Text(up["name"]), meta.name)))
		kind := strings.ToLower(strings.TrimSpace(cmp.Or(stdio.Text(up["kind"]), meta.kind)))
		ri := stdio.Map(up["rawInput"])
		if ri == nil {
			ri = meta.rawInput
		}
		if kind == "edit" || name == "edit_file" || name == "write_file" {
			agyCollectFromRawInput(acc, name, cmp.Or(agyFirstLocationPath(up), meta.path), ri, normPath)
		}
	}
	return acc.Files()
}

func agyFirstLocationPath(up map[string]any) string {
	locs := stdio.List(up["locations"])
	if len(locs) == 0 {
		return ""
	}
	return stdio.Text(stdio.Map(locs[0])["path"])
}

func agyExtractTextBlocks(raw any) string {
	blocks := stdio.List(raw)
	if len(blocks) == 0 {
		return ""
	}
	var parts []string
	for _, b := range blocks {
		m := stdio.Map(b)
		if m == nil {
			continue
		}
		switch stdio.Text(m["type"]) {
		case "text":
			if t := stdio.Text(m["text"]); t != "" {
				parts = append(parts, t)
			}
		case "content":
			if inner := stdio.Map(m["content"]); inner != nil && stdio.Text(inner["type"]) == "text" {
				if t := stdio.Text(inner["text"]); t != "" {
					parts = append(parts, t)
				}
			}
		}
	}
	return strings.Join(parts, "\n")
}

func agyAddStructuredDiffs(acc *timeline.SessionDiffAccumulator, raw any, normPath func(string) string) bool {
	blocks := stdio.List(raw)
	if len(blocks) == 0 {
		return false
	}
	matched := false
	for _, b := range blocks {
		m := stdio.Map(b)
		if m == nil || stdio.Text(m["type"]) != "diff" {
			continue
		}
		path := cmp.Or(stdio.Text(m["path"]), stdio.Text(m["filePath"]), stdio.Text(m["file_path"]))
		oldText, oldOK := m["oldText"].(string)
		newText, newOK := m["newText"].(string)
		if !oldOK && m["oldText"] == nil && newOK {
			oldText, oldOK = "", true
		}
		if !newOK && m["newText"] == nil && oldOK {
			newText, newOK = "", true
		}
		if path != "" && oldOK && newOK {
			acc.AddDiffBlock(normPath(path), oldText, newText)
			matched = true
		}
	}
	return matched
}

func agyCollectFromRawInput(acc *timeline.SessionDiffAccumulator, name, fallbackPath string, ri map[string]any, normPath func(string) string) {
	if len(ri) == 0 {
		return
	}
	path := cmp.Or(stdio.Text(ri["Path"]), stdio.Text(ri["file_path"]), stdio.Text(ri["filePath"]), stdio.Text(ri["path"]), fallbackPath)
	if path == "" {
		return
	}
	path = normPath(path)
	if name == "write_file" {
		if content, ok := ri["Content"].(string); ok {
			acc.AddDiffBlock(path, "", content)
			return
		}
		if content, ok := ri["content"].(string); ok {
			acc.AddDiffBlock(path, "", content)
			return
		}
	}
	for _, key := range []string{"Edits", "edits"} {
		if edits := stdio.List(ri[key]); len(edits) > 0 {
			for _, raw := range edits {
				if e := stdio.Map(raw); e != nil {
					oldText, oldOK := agyFirstStrOK(e, "Target", "old_string", "old_str", "oldText")
					newText, newOK := agyFirstStrOK(e, "Replacement", "new_string", "new_str", "newText")
					if oldOK && newOK {
						acc.AddDiffBlock(path, oldText, newText)
					}
				}
			}
			return
		}
	}
	oldText, oldOK := agyFirstStrOK(ri, "Target", "old_string", "old_str", "oldText")
	newText, newOK := agyFirstStrOK(ri, "Replacement", "new_string", "new_str", "newText")
	if oldOK && newOK {
		acc.AddDiffBlock(path, oldText, newText)
	}
}

func agyFirstStrOK(m map[string]any, keys ...string) (string, bool) {
	for _, k := range keys {
		if v, ok := m[k].(string); ok {
			return v, true
		}
	}
	return "", false
}
