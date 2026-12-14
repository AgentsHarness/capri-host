package pi

import (
	"encoding/base64"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// Pi's built-ins normally return up to 50 KiB of text. Extensions and the
// programmatic structuredContent output do not share that limit.
const (
	toolTextBytes    = 64 << 10
	toolPreviewBytes = 8 << 10
	toolImageBytes   = 2 << 20 // base64, shared by all images in one result
	toolPreviewEvery = 200 * time.Millisecond
	toolBlockLimit   = 128
)

// The stdio reader serializes frames, but Pi can interleave parallel calls.
type toolCalls struct {
	cwd    string
	active map[string]*toolCall
}

type toolCall struct {
	name       string
	args       object
	started    time.Time
	preview    time.Time
	clipped    bool
	writeLines int
}

func toolKind(name string) string {
	switch name {
	case "bash", "powershell":
		return "execute"
	case "read", "edit", "write":
		return name
	case "grep", "find":
		return "search"
	case "ls":
		return "list_dir"
	}
	return "other"
}

func (calls *toolCalls) event(frame object, now time.Time) protocol.Event {
	id := stdio.Text(frame["toolCallId"])
	if id == "" || len(id) > 1024 {
		return protocol.Event{}
	}
	start := frame["type"] == "tool_execution_start"
	preview := frame["type"] == "tool_execution_update"
	call := calls.active[id]
	if start || call == nil {
		if preview {
			return protocol.Event{} // Never reopen a settled call.
		}
		call = newToolCall(frame, now)
	}
	item := &protocol.Tool{ID: id, Title: call.name, Kind: toolKind(call.name), Status: "in_progress", Extra: object{"runtimeId": "pi", "toolFormat": "pi.text.v1"}}
	if start {
		if calls.active == nil {
			calls.active = make(map[string]*toolCall)
		}
		calls.active[id] = call
		item.RawInput = call.args
		call.locate(item, calls.cwd, nil)
		return protocol.Event{Type: protocol.ToolCall, Tool: item}
	}

	result := stdio.Map(frame["result"])
	budget := toolTextBytes
	if preview {
		result = stdio.Map(frame["partialResult"])
		// Bash starts with an empty snapshot, immediately followed by stdout.
		if len(stdio.List(result["content"])) == 0 || !call.preview.IsZero() && now.Sub(call.preview) < toolPreviewEvery {
			return protocol.Event{}
		}
		budget = toolPreviewBytes
		item.Extra["transient"] = true
	} else {
		delete(calls.active, id)
		item.Status = "completed"
		if frame["isError"] == true || frame["isError"] == nil && result["isError"] == true {
			item.Status = "failed"
		}
	}

	content, clipped := toolContent(result, budget, item.Kind == "execute", preview)
	if preview {
		if len(content) == 0 {
			return protocol.Event{}
		}
		call.preview = now
	}
	details := stdio.Map(result["details"])
	out := object{}
	if raw := result["details"]; raw != nil {
		value, cut := toolDetails(raw, budget)
		out["details"] = value
		clipped = clipped || cut
	}
	if clipped || call.clipped || stdio.Map(details["truncation"])["truncated"] == true || details["linesTruncated"] == true ||
		count(details["entryLimitReached"]) > 0 || count(details["matchLimitReached"]) > 0 || count(details["resultLimitReached"]) > 0 {
		out["truncated"] = true
	}
	if duration, ok := frame["durationMs"].(float64); ok && duration >= 0 {
		out["durationMs"] = duration
	} else if !call.started.IsZero() && now.After(call.started) {
		out["durationMs"] = now.Sub(call.started).Milliseconds()
	}
	if item.Status == "completed" {
		toolSummary(call.name, content, out)
		if call.name == "edit" || call.name == "write" {
			content = call.editContent(content, out, details)
		}
	}
	if !preview && item.Kind == "execute" {
		bashExit(out, result, item.Status == "failed")
	}
	call.locate(item, calls.cwd, details)
	item.Content, item.RawOutput = content, out
	return protocol.Event{Type: protocol.ToolUpdate, Tool: item}
}

func newToolCall(frame object, now time.Time) *toolCall {
	name, _ := clipToolText(stdio.Text(frame["toolName"]), 256, false)
	args := stdio.Map(frame["args"])
	call := &toolCall{name: name, started: now, args: args}
	if name == "write" {
		body := stdio.Text(args["content"])
		call.writeLines = strings.Count(body, "\n")
		if body != "" && !strings.HasSuffix(body, "\n") {
			call.writeLines++
		}
	}
	if !fitsToolBudget(args, toolTextBytes) {
		call.clipped = true
		call.args = object{}
		for _, key := range []string{"path", "command", "pattern", "glob", "content"} {
			if value, ok := args[key].(string); ok {
				call.args[key], _ = clipToolText(value, toolPreviewBytes, false)
			}
		}
	}
	return call
}

func (call *toolCall) locate(item *protocol.Tool, cwd string, details object) {
	path := strings.TrimPrefix(stdio.Text(call.args["path"]), "@")
	if path == "" && (item.Kind == "search" || item.Kind == "list_dir") {
		path = "."
	}
	if path == "" || len(path) > 4096 {
		return
	}
	if path == "~" || strings.HasPrefix(path, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			path = filepath.Join(home, strings.TrimPrefix(path, "~"))
		}
	} else if !filepath.IsAbs(path) {
		path = filepath.Join(cwd, path)
	}
	location := object{"path": path}
	if line := count(details["firstChangedLine"]); line > 0 {
		location["line"] = line
	} else if offset := count(call.args["offset"]); call.name == "read" && offset > 0 {
		location["line"] = offset
	}
	item.Extra["locations"] = []any{location}
}

func fitsToolBudget(value any, limit int) bool {
	// Reject oversized text before Marshal allocates an escaped copy.
	for _, field := range stdio.Map(value) {
		if len(stdio.Text(field)) > limit || len(stdio.List(field)) > limit/2 {
			return false
		}
	}
	data, err := json.Marshal(value)
	return err == nil && len(data) <= limit
}

func clipToolText(text string, limit int, tail bool) (string, bool) {
	if len(text) <= limit {
		return text, false
	}
	if tail {
		start := len(text) - limit
		for start < len(text) && !utf8.RuneStart(text[start]) {
			start++
		}
		return strings.Clone(text[start:]), true
	}
	for limit > 0 && !utf8.RuneStart(text[limit]) {
		limit--
	}
	return strings.Clone(text[:limit]), true
}

func toolContent(result object, budget int, tail, preview bool) ([]any, bool) {
	content := []any{}
	images := toolImageBytes
	clipped := false
	for i, part := range stdio.List(result["content"]) {
		if i >= toolBlockLimit {
			return content, true
		}
		block := stdio.Map(part)
		var inner object
		switch block["type"] {
		case "image":
			data, mime := stdio.Text(block["data"]), stdio.Text(block["mimeType"])
			if preview || data == "" || len(data) > images || !strings.HasPrefix(mime, "image/") || len(mime) > 80 {
				clipped = true
				continue
			}
			if _, err := base64.StdEncoding.DecodeString(data); err != nil {
				clipped = true
				continue
			}
			images -= len(data)
			inner = object{"type": "image", "mimeType": mime, "data": data}
		default:
			text, cut := clipToolText(stdio.Text(block["text"]), budget, tail)
			clipped = clipped || cut
			if text == "" {
				continue
			}
			budget -= len(text)
			inner = object{"type": "text", "text": text}
		}
		content = append(content, object{"type": "content", "content": inner})
	}
	return content, clipped
}

func toolDetails(value any, budget int) (any, bool) {
	details := stdio.Map(value)
	if trunc := stdio.Map(details["truncation"]); trunc != nil {
		// Pi embeds a second copy of stdout in truncation.content.
		details, trunc = maps.Clone(details), maps.Clone(trunc)
		delete(trunc, "content")
		details["truncation"] = trunc
		value = details
	}
	if fitsToolBudget(value, budget) {
		return value, false
	}
	compact := object{}
	for _, key := range []string{"firstChangedLine", "truncation", "fullOutputPath", "fullOutputError", "imageUnsupportedByModel", "diff", "patch"} {
		if v := details[key]; v != nil {
			compact[key] = v
			if !fitsToolBudget(compact, budget) {
				delete(compact, key)
			}
		}
	}
	return compact, true
}

var grepLine = regexp.MustCompile(`^(.+?)(:[0-9]+: |-[0-9]+- )`)

// Keep small header fields available after lite projection strips content.
func toolSummary(name string, content []any, out object) {
	var matches, entries int
	files := map[string]bool{}
	for _, block := range content {
		part := stdio.Map(stdio.Map(block)["content"])
		if part["type"] == "image" {
			out["imageMime"] = part["mimeType"]
			continue
		}
		if name != "grep" && name != "find" && name != "ls" {
			continue
		}
		text := stdio.Text(part["text"])
		if out["truncated"] == true {
			text, _, _ = strings.Cut(text, "\n\n[")
		}
		if (name == "ls" && text == "(empty directory)") || (name == "find" && text == "No files found matching pattern") {
			continue
		}
		for line := range strings.SplitSeq(text, "\n") {
			if line != "" {
				entries++
			}
			if name == "grep" {
				if m := grepLine.FindStringSubmatch(line); m != nil && m[2][0] == ':' {
					matches++
					files[m[1]] = true
				}
			}
		}
	}
	switch name {
	case "grep":
		out["matchCount"], out["fileCount"] = matches, len(files)
	case "find":
		out["matchCount"], out["fileCount"] = entries, entries
	case "ls":
		out["entryCount"] = entries
	}
}

func bashExit(out, result object, failed bool) {
	// structuredContent is not saved to native JSONL. Pi appends the same
	// nonzero code to the last text block before serializing toolResult.
	if code, ok := stdio.Map(result["structuredContent"])["exit_code"].(float64); ok {
		out["exitCode"] = code
	} else if !failed {
		out["exitCode"] = 0
	} else if parts := stdio.List(result["content"]); len(parts) > 0 {
		text := strings.TrimRight(stdio.Text(stdio.Map(parts[len(parts)-1])["text"]), "\r\n")
		last := text[strings.LastIndexByte(text, '\n')+1:]
		if value, ok := strings.CutPrefix(last, "Command exited with code "); ok {
			if code, err := strconv.Atoi(value); err == nil {
				out["exitCode"] = code
			}
		}
	}
}

func (call *toolCall) editContent(content []any, out, details object) []any {
	path := stdio.Text(call.args["path"])
	if len(path) > 4096 {
		path = ""
	}
	if call.name == "write" {
		if text, ok := call.args["content"].(string); ok {
			out["insertions"] = call.writeLines
			if text != "" {
				content = append(content, object{"type": "diff", "path": path, "oldText": "", "newText": text})
			}
		}
		return content
	}
	// Pi's numbered diff is authoritative after fuzzy matching. Only fall
	// back to the requested replacements if there is no usable result diff.
	if diff := stdio.Text(details["diff"]); diff != "" {
		ins, del := 0, 0
		for line := range strings.SplitSeq(diff, "\n") {
			if strings.HasPrefix(line, "+") {
				ins++
			} else if strings.HasPrefix(line, "-") {
				del++
			}
		}
		if ins+del > 0 {
			out["insertions"], out["deletions"] = ins, del
			if summary := stdio.Map(out["details"]); summary != nil {
				if summary["diff"] == nil {
					prefix, _ := clipToolText(diff, toolPreviewBytes, false)
					summary["diff"] = prefix
				}
				return content
			}
		}
	}
	edits := stdio.List(call.args["edits"])
	for i := 0; i <= len(edits); i++ {
		edit := call.args // Legacy oldText/newText can accompany edits[].
		if i < len(edits) {
			edit = stdio.Map(edits[i])
		}
		before, oldOK := edit["oldText"].(string)
		after, newOK := edit["newText"].(string)
		if !oldOK || !newOK || before == after {
			continue
		}
		if len(content) >= toolBlockLimit || i*len(path) > toolTextBytes {
			out["truncated"] = true
			break
		}
		diff := object{"type": "diff", "path": path, "oldText": before, "newText": after}
		if i == 0 && count(details["firstChangedLine"]) > 0 {
			diff["newLine"] = details["firstChangedLine"]
		}
		content = append(content, diff)
	}
	return content
}
