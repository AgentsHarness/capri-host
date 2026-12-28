package timeline

import (
	"fmt"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

const maxSessionDiffTotalBytes = 2 << 20 // 2 MiB total patch cap
const maxSessionDiffFiles = 200

// SessionDiffFile is the normalized per-file diff payload served by catalog.changes.
type SessionDiffFile struct {
	Path      string `json:"path"`
	Patch     string `json:"patch"`
	Additions int    `json:"additions"`
	Deletions int    `json:"deletions"`
	Status    string `json:"status,omitempty"`
}

type sessionDiffEntry struct {
	path      string
	patch     strings.Builder
	additions int
	deletions int
	status    string
}

// SessionDiffAccumulator merges tool-level diffs across a session timeline,
// preserving first-seen file order and normalizing paths relative to cwd.
type SessionDiffAccumulator struct {
	cwd        string
	entries    map[string]*sessionDiffEntry
	order      []string
	totalBytes int
}

func NewSessionDiffAccumulator(cwd string) *SessionDiffAccumulator {
	if cwd != "" {
		cwd = filepath.Clean(cwd)
	}
	return &SessionDiffAccumulator{
		cwd:     cwd,
		entries: make(map[string]*sessionDiffEntry),
	}
}

func (a *SessionDiffAccumulator) normalizePath(raw string) string {
	p := strings.TrimSpace(raw)
	if p == "" || p == "/dev/null" {
		return ""
	}
	p = strings.TrimPrefix(p, "a/")
	p = strings.TrimPrefix(p, "b/")
	if a.cwd != "" && filepath.IsAbs(p) {
		clean := filepath.Clean(p)
		if rel, err := filepath.Rel(a.cwd, clean); err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return filepath.ToSlash(rel)
		}
	}
	return filepath.ToSlash(p)
}

func (a *SessionDiffAccumulator) AddPatch(rawPath, patch, status string) {
	path := a.normalizePath(rawPath)
	if path == "" {
		return
	}
	trimmed := strings.Trim(patch, "\r\n")
	if trimmed == "" {
		return
	}
	entry, exists := a.entries[path]
	if !exists {
		if len(a.order) >= maxSessionDiffFiles {
			return
		}
		entry = &sessionDiffEntry{path: path, status: status}
		a.entries[path] = entry
		a.order = append(a.order, path)
	} else if status != "" && entry.status != "" && entry.status != status {
		entry.status = "modified"
	} else if entry.status == "" {
		entry.status = status
	}

	remaining := maxSessionDiffTotalBytes - a.totalBytes
	if remaining <= 0 {
		return
	}
	if len(trimmed)+1 > remaining {
		return
	}

	if entry.patch.Len() > 0 {
		entry.patch.WriteByte('\n')
		a.totalBytes++
	}
	entry.patch.WriteString(trimmed)
	entry.patch.WriteByte('\n')
	a.totalBytes += len(trimmed) + 1

	for line := range strings.SplitSeq(trimmed, "\n") {
		if strings.HasPrefix(line, "+++ ") || strings.HasPrefix(line, "--- ") || strings.HasPrefix(line, "diff --git ") {
			continue
		}
		if strings.HasPrefix(line, "+") {
			entry.additions++
		} else if strings.HasPrefix(line, "-") {
			entry.deletions++
		}
	}
}

func (a *SessionDiffAccumulator) AddDiffBlock(rawPath, oldText, newText string) {
	path := a.normalizePath(rawPath)
	if path == "" || oldText == newText {
		return
	}
	patch, _, _ := UnifiedPatch(path, oldText, newText, 3)
	if patch == "" {
		return
	}
	status := "modified"
	if oldText == "" {
		status = "added"
	} else if newText == "" {
		status = "deleted"
	}
	a.AddPatch(path, patch, status)
}

func (a *SessionDiffAccumulator) AddMultiFilePatch(rawPatch string) {
	text := strings.ReplaceAll(rawPatch, "\r\n", "\n")
	if strings.TrimSpace(text) == "" {
		return
	}
	if strings.Contains(text, "*** Begin Patch") || strings.Contains(text, "*** Update File:") || strings.Contains(text, "*** Add File:") || strings.Contains(text, "*** Delete File:") {
		a.addApplyPatchFormat(text)
		return
	}
	walkUnifiedPatch(text, func(path, status string, lines []string) {
		a.AddPatch(path, strings.Join(lines, "\n"), status)
	})
}

// UnifiedPatchPaths recovers paths for providers returning only a raw diff.
func UnifiedPatchPaths(text string) []string {
	var paths []string
	walkUnifiedPatch(text, func(path, _ string, _ []string) {
		paths = append(paths, path)
	})
	return paths
}

func walkUnifiedPatch(text string, visit func(string, string, []string)) {
	lines := strings.Split(text, "\n")
	var sections [][]string
	var cur []string
	flush := func() {
		if len(cur) > 0 {
			sections = append(sections, cur)
			cur = nil
		}
	}
	oldLeft, newLeft := 0, 0
	for i, line := range lines {
		inHunk := oldLeft > 0 || newLeft > 0
		if strings.HasPrefix(line, "diff --git ") {
			flush()
			oldLeft, newLeft = 0, 0
		} else if !inHunk && strings.HasPrefix(line, "--- ") && i+1 < len(lines) && strings.HasPrefix(lines[i+1], "+++ ") {
			if len(cur) > 0 && !(len(cur) == 1 && strings.HasPrefix(cur[0], "diff --git ")) && !sectionOnlyHeader(cur) {
				flush()
			}
			oldLeft, newLeft = 0, 0
		} else if strings.HasPrefix(line, "@@") {
			oldLeft, newLeft = parseHunkSpan(line)
		} else if inHunk {
			if strings.HasPrefix(line, "+") {
				newLeft--
			} else if strings.HasPrefix(line, "-") {
				oldLeft--
			} else if strings.HasPrefix(line, " ") || line == "" {
				oldLeft--
				newLeft--
			}
		}
		cur = append(cur, line)
	}
	flush()

	for _, sec := range sections {
		var oldPath, newPath string
		for i, line := range sec {
			if strings.HasPrefix(line, "--- ") && i+1 < len(sec) && strings.HasPrefix(sec[i+1], "+++ ") {
				oldPath = strings.TrimSpace(strings.TrimPrefix(line, "--- "))
				newPath = strings.TrimSpace(strings.TrimPrefix(sec[i+1], "+++ "))
				break
			}
		}
		if oldPath == "" && newPath == "" {
			continue
		}
		// Strip trailing tab timestamp if present in unified diff header.
		if p, _, ok := strings.Cut(oldPath, "\t"); ok {
			oldPath = strings.TrimSpace(p)
		}
		if p, _, ok := strings.Cut(newPath, "\t"); ok {
			newPath = strings.TrimSpace(p)
		}
		target := newPath
		status := "modified"
		if oldPath == "/dev/null" {
			status = "added"
		} else if newPath == "/dev/null" {
			target = oldPath
			status = "deleted"
		}
		visit(target, status, sec)
	}
}

func (a *SessionDiffAccumulator) addApplyPatchFormat(text string) {
	lines := strings.Split(text, "\n")
	var (
		curPath   string
		curStatus string
		body      []string
	)
	flush := func() {
		if curPath == "" || len(body) == 0 {
			curPath, curStatus, body = "", "", nil
			return
		}
		var b strings.Builder
		switch curStatus {
		case "added":
			var linesOut []string
			for _, l := range body {
				if after, ok := strings.CutPrefix(l, "+"); ok {
					linesOut = append(linesOut, after)
				}
			}
			a.AddDiffBlock(curPath, "", strings.Join(linesOut, "\n"))
		case "deleted":
			var linesOut []string
			for _, l := range body {
				if after, ok := strings.CutPrefix(l, "-"); ok {
					linesOut = append(linesOut, after)
				}
			}
			a.AddDiffBlock(curPath, strings.Join(linesOut, "\n"), "")
		default:
			fmt.Fprintf(&b, "--- a/%s\n+++ b/%s\n", a.normalizePath(curPath), a.normalizePath(curPath))
			var hunk []string
			oldN, newN := 0, 0
			emitHunk := func() {
				if len(hunk) == 0 {
					return
				}
				fmt.Fprintf(&b, "@@ -1,%d +1,%d @@\n", max(0, oldN), max(0, newN))
				for _, hl := range hunk {
					b.WriteString(hl)
					b.WriteByte('\n')
				}
				hunk, oldN, newN = nil, 0, 0
			}
			for _, l := range body {
				if strings.HasPrefix(l, "@@") {
					emitHunk()
					continue
				}
				if strings.HasPrefix(l, "+") {
					hunk = append(hunk, l)
					newN++
				} else if strings.HasPrefix(l, "-") {
					hunk = append(hunk, l)
					oldN++
				} else if strings.HasPrefix(l, " ") {
					hunk = append(hunk, l)
					oldN++
					newN++
				}
			}
			emitHunk()
			a.AddPatch(curPath, b.String(), "modified")
		}
		curPath, curStatus, body = "", "", nil
	}

	for _, line := range lines {
		switch {
		case strings.HasPrefix(line, "*** Begin Patch"), strings.HasPrefix(line, "*** End Patch"):
			flush()
		case strings.HasPrefix(line, "*** Add File:"):
			flush()
			curPath = strings.TrimSpace(strings.TrimPrefix(line, "*** Add File:"))
			curStatus = "added"
		case strings.HasPrefix(line, "*** Update File:"):
			flush()
			curPath = strings.TrimSpace(strings.TrimPrefix(line, "*** Update File:"))
			curStatus = "modified"
		case strings.HasPrefix(line, "*** Delete File:"):
			flush()
			curPath = strings.TrimSpace(strings.TrimPrefix(line, "*** Delete File:"))
			curStatus = "deleted"
		case strings.HasPrefix(line, "*** Move to:"):
			if moved := strings.TrimSpace(strings.TrimPrefix(line, "*** Move to:")); moved != "" {
				curPath = moved
			}
		case curPath != "":
			body = append(body, line)
		}
	}
	flush()
}

var hunkSpanRe = regexp.MustCompile(`^@@ -\d+(?:,(\d+))? \+\d+(?:,(\d+))? @@`)

func parseHunkSpan(line string) (oldLeft, newLeft int) {
	m := hunkSpanRe.FindStringSubmatch(line)
	if m == nil {
		return 0, 0
	}
	oldLeft = 1
	if m[1] != "" {
		if n, err := strconv.Atoi(m[1]); err == nil {
			oldLeft = n
		}
	}
	newLeft = 1
	if m[2] != "" {
		if n, err := strconv.Atoi(m[2]); err == nil {
			newLeft = n
		}
	}
	return oldLeft, newLeft
}

func sectionOnlyHeader(lines []string) bool {
	for _, l := range lines {
		if strings.HasPrefix(l, "diff --git ") || strings.HasPrefix(l, "index ") ||
			strings.HasPrefix(l, "new file") || strings.HasPrefix(l, "deleted file") ||
			strings.HasPrefix(l, "similarity ") || strings.HasPrefix(l, "rename ") {
			continue
		}
		return false
	}
	return true
}

// piDiffLineRe matches Pi's numbered diff lines, e.g. "  1 same", "- 2 old", "+14 new".
var piDiffLineRe = regexp.MustCompile(`^([ +-])\s*(\d+)\s?(.*)$`)

// AddPiNumberedDiff converts Pi's numbered edit diff output into unified diff hunks.
func (a *SessionDiffAccumulator) AddPiNumberedDiff(rawPath, numbered string) {
	path := a.normalizePath(rawPath)
	if path == "" || strings.TrimSpace(numbered) == "" {
		return
	}
	type hunkLine struct {
		prefix string
		text   string
	}
	type hunk struct {
		oldStart, newStart int
		oldCount, newCount int
		lines              []hunkLine
	}
	var hunks []hunk
	var cur *hunk
	flush := func() {
		if cur != nil && len(cur.lines) > 0 {
			hunks = append(hunks, *cur)
		}
		cur = nil
	}
	for raw := range strings.SplitSeq(strings.ReplaceAll(numbered, "\r\n", "\n"), "\n") {
		if strings.TrimSpace(raw) == "..." {
			flush()
			continue
		}
		m := piDiffLineRe.FindStringSubmatch(raw)
		if m == nil {
			continue
		}
		prefix := m[1]
		num, _ := strconv.Atoi(m[2])
		text := m[3]
		if cur == nil {
			cur = &hunk{oldStart: num, newStart: num}
		}
		cur.lines = append(cur.lines, hunkLine{prefix: prefix, text: text})
		switch prefix {
		case " ":
			cur.oldCount++
			cur.newCount++
		case "-":
			cur.oldCount++
		case "+":
			cur.newCount++
		}
	}
	flush()
	if len(hunks) == 0 {
		return
	}
	var b strings.Builder
	fmt.Fprintf(&b, "--- a/%s\n+++ b/%s\n", path, path)
	for _, h := range hunks {
		fmt.Fprintf(&b, "@@ -%d,%d +%d,%d @@\n", h.oldStart, h.oldCount, h.newStart, h.newCount)
		for _, l := range h.lines {
			b.WriteString(l.prefix)
			b.WriteString(l.text)
			b.WriteByte('\n')
		}
	}
	a.AddPatch(path, b.String(), "modified")
}

// CollectFromReplay scans normalized session replay envelopes and aggregates
// completed file edits (Codex/AGY patch.v1, Pi diff/details.diff, DSH file tools).
func (a *SessionDiffAccumulator) CollectFromReplay(rows []map[string]any) {
	type callMeta struct {
		title    string
		kind     string
		format   string
		path     string
		rawInput map[string]any
	}
	calls := make(map[string]callMeta)
	for _, row := range rows {
		params, _ := row["params"].(map[string]any)
		up, _ := params["update"].(map[string]any)
		if up == nil {
			continue
		}
		id, _ := up["toolCallId"].(string)
		eventKind, _ := up["sessionUpdate"].(string)
		switch eventKind {
		case "tool_call":
			meta := callMeta{
				title:  strField(up, "title"),
				kind:   strField(up, "kind"),
				format: strField(up, "toolFormat"),
				path:   firstLocationPath(up),
			}
			if ri, ok := up["rawInput"].(map[string]any); ok {
				meta.rawInput = ri
				if meta.path == "" {
					meta.path = firstStr(ri, "path", "file_path", "filePath")
				}
			}
			if id != "" {
				calls[id] = meta
			}

		case "tool_call_update":
			if strField(up, "status") != "completed" {
				continue
			}
			meta := calls[id]
			format := strField(up, "toolFormat")
			if format == "" {
				format = meta.format
			}
			path := firstLocationPath(up)
			if path == "" {
				path = meta.path
			}
			// 1. patch.v1 (Codex fileChange, AGY file edit)
			if format == "patch.v1" {
				if text := extractTextBlocks(up["content"]); text != "" {
					a.AddMultiFilePatch(text)
					continue
				}
			}
			// 2. Structured diff content blocks (Pi write / edit fallback)
			if addStructuredDiffs(a, up["content"]) {
				continue
			}
			// 3. Pi authoritative numbered edit diff inside rawOutput.details.diff
			if rawOut, ok := up["rawOutput"].(map[string]any); ok {
				if details, ok := rawOut["details"].(map[string]any); ok {
					if diff := strField(details, "diff"); diff != "" && path != "" {
						a.AddPiNumberedDiff(path, diff)
						continue
					}
				}
			}
			// 4. DSH offline/post-restart fallback from tool call rawInput
			if format == "dsh.file.v1" || isDSHFileTool(meta.title) {
				a.collectFromRawInput(meta.title, meta.rawInput)
			}
		}
	}
}

func isDSHFileTool(title string) bool {
	switch strings.ToLower(strings.TrimSpace(title)) {
	case "write", "edit", "str_replace_editor", "apply_patch":
		return true
	}
	return false
}

func (a *SessionDiffAccumulator) collectFromRawInput(title string, ri map[string]any) {
	if len(ri) == 0 {
		return
	}
	name := strings.ToLower(strings.TrimSpace(title))
	if name == "apply_patch" {
		if patch := firstStr(ri, "patch", "input"); patch != "" {
			a.AddMultiFilePatch(patch)
		}
		return
	}
	path := firstStr(ri, "path", "file_path", "filePath")
	if path == "" {
		return
	}
	if name == "write" {
		if content, ok := ri["content"].(string); ok {
			a.AddDiffBlock(path, "", content)
		}
		return
	}
	if edits, ok := ri["edits"].([]any); ok {
		for _, raw := range edits {
			if e, ok := raw.(map[string]any); ok {
				oldText, oldOK := firstStrOK(e, "old_string", "old_str", "oldText")
				newText, newOK := firstStrOK(e, "new_string", "new_str", "newText")
				if oldOK && newOK {
					a.AddDiffBlock(path, oldText, newText)
				}
			}
		}
		return
	}
	oldText, oldOK := firstStrOK(ri, "old_string", "old_str", "oldText")
	newText, newOK := firstStrOK(ri, "new_string", "new_str", "newText")
	if oldOK && newOK {
		a.AddDiffBlock(path, oldText, newText)
		return
	}
	if content, ok := ri["file_text"].(string); ok {
		a.AddDiffBlock(path, "", content)
	}
}

func addStructuredDiffs(a *SessionDiffAccumulator, raw any) bool {
	blocks, ok := raw.([]any)
	if !ok {
		return false
	}
	matched := false
	for _, b := range blocks {
		m, ok := b.(map[string]any)
		if !ok {
			continue
		}
		if strField(m, "type") != "diff" {
			continue
		}
		path := strField(m, "path")
		oldText, oldOK := m["oldText"].(string)
		newText, newOK := m["newText"].(string)
		if path != "" && oldOK && newOK {
			a.AddDiffBlock(path, oldText, newText)
			matched = true
		}
	}
	return matched
}

func extractTextBlocks(raw any) string {
	blocks, ok := raw.([]any)
	if !ok {
		return ""
	}
	var parts []string
	for _, b := range blocks {
		m, ok := b.(map[string]any)
		if !ok {
			continue
		}
		if strField(m, "type") == "text" {
			if t := strField(m, "text"); t != "" {
				parts = append(parts, t)
			}
		} else if strField(m, "type") == "content" {
			if inner, ok := m["content"].(map[string]any); ok && strField(inner, "type") == "text" {
				if t := strField(inner, "text"); t != "" {
					parts = append(parts, t)
				}
			}
		}
	}
	return strings.Join(parts, "\n")
}

func firstLocationPath(up map[string]any) string {
	locs, ok := up["locations"].([]any)
	if !ok || len(locs) == 0 {
		return ""
	}
	if loc, ok := locs[0].(map[string]any); ok {
		return strField(loc, "path")
	}
	return ""
}

func strField(m map[string]any, key string) string {
	v, _ := m[key].(string)
	return v
}

func firstStr(m map[string]any, keys ...string) string {
	v, _ := firstStrOK(m, keys...)
	return v
}

func firstStrOK(m map[string]any, keys ...string) (string, bool) {
	for _, k := range keys {
		if v, ok := m[k].(string); ok {
			return v, true
		}
	}
	return "", false
}

// Files returns the aggregated per-file diffs in first-seen order (never nil).
func (a *SessionDiffAccumulator) Files() []SessionDiffFile {
	out := make([]SessionDiffFile, 0, len(a.order))
	for _, path := range a.order {
		e := a.entries[path]
		if e.patch.Len() == 0 {
			continue
		}
		out = append(out, SessionDiffFile{
			Path:      e.path,
			Patch:     e.patch.String(),
			Additions: e.additions,
			Deletions: e.deletions,
			Status:    e.status,
		})
	}
	return out
}
