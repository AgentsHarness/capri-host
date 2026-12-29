package rpc

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"strconv"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

var agyReadImageNoticeRE = regexp.MustCompile(`(?i)^Showing binary file of type (image/(?:png|jpeg|webp|gif|bmp|svg\+xml))(?:\s*\([^)\r\n]*\))?\s*$`)

func extractAGYImageNoticeMime(text string) string {
	m := agyReadImageNoticeRE.FindStringSubmatch(strings.TrimSpace(text))
	if len(m) < 2 {
		return ""
	}
	return strings.ToLower(m[1])
}

func firstContentText(content any) string {
	for _, raw := range stdio.List(content) {
		block := stdio.Map(raw)
		if block == nil {
			continue
		}
		if inner := stdio.Map(block["content"]); inner != nil {
			if text := stdio.Text(inner["text"]); text != "" {
				return text
			}
		}
		if text := stdio.Text(block["text"]); text != "" {
			return text
		}
	}
	return ""
}

// ACP updates and approval requests may carry just the call ID. Keep only
// active metadata, scoped to this peer and never shared with a resumed turn.
type pendingTool struct {
	title, kind, approval string
	declined, cancelled   bool
}

func (connection *peer) startTool(tool *protocol.Tool, approval string) {
	if tool.ID == "" {
		return
	}
	connection.mu.Lock()
	defer connection.mu.Unlock()
	if connection.tools == nil {
		connection.tools = make(map[string]*pendingTool)
	}
	connection.tools[tool.ID] = &pendingTool{title: tool.Title, kind: tool.Kind, approval: approval}
}

func (connection *peer) approval(id string) (string, func(bool, bool)) {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	tool := connection.tools[id]
	if tool == nil {
		return "", func(bool, bool) {}
	}
	return tool.approval, func(declined, cancelled bool) {
		connection.mu.Lock()
		defer connection.mu.Unlock()
		tool.declined, tool.cancelled = declined, cancelled
	}
}

func (connection *peer) updateTool(tool *protocol.Tool, out object) {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	pending := connection.tools[tool.ID]
	if pending == nil {
		return
	}
	if tool.Title == "" {
		tool.Title = pending.title
	}
	if tool.Kind == "" || tool.Kind == "other" {
		tool.Kind = pending.kind
	}
	if tool.Status != "completed" && tool.Status != "failed" {
		return
	}
	delete(connection.tools, tool.ID)
	if pending.cancelled {
		tool.Status = "failed"
		out["cancelled"] = true
		delete(out, "declined")
	} else if pending.declined {
		tool.Status = "failed"
		out["declined"] = true
	}
}

func toolText(text string) []any {
	return []any{object{"type": "content", "content": object{"type": "text", "text": text}}}
}

// Harness logs encode arguments as JSON strings. Codex tools can supply the
// same arguments as a JSON value. Keep opaque input if decoding fails.
func toolArguments(value any) any {
	if raw, ok := value.(string); ok {
		var decoded any
		if json.Unmarshal([]byte(raw), &decoded) == nil {
			return decoded
		}
	}
	return value
}

func describeDSHTool(tool *protocol.Tool) {
	tool.Extra["runtimeId"] = "dsh"
	switch tool.Title {
	case "bash", "pwsh":
		tool.Kind = "execute"
	case "write", "edit", "read":
		tool.Kind = tool.Title
	case "ask_user_question", "AskUserQuestion":
		tool.Extra["toolFormat"] = "question.answers.v1"
	}
	switch tool.Kind {
	case "write", "edit", "read":
		tool.Extra["toolFormat"] = "dsh.file.v1"
	case "execute":
		tool.Extra["toolFormat"] = "command.v1"
	}
}

func (connection *peer) acpTool(update object) {
	tool := &protocol.Tool{
		ID: stdio.Text(update["toolCallId"]), Kind: stdio.Text(update["kind"]),
		Title: stdio.Text(update["title"]), Status: stdio.Text(update["status"]),
		RawInput: toolArguments(update["rawInput"]), Extra: maps.Clone(update),
	}
	kind := protocol.Kind(stdio.Text(update["sessionUpdate"]))
	out := object{}
	maps.Copy(out, stdio.Map(update["rawOutput"]))
	if kind == protocol.ToolUpdate {
		connection.updateTool(tool, out)
	}
	if connection.driver != nil && connection.driver.Kind == "agy" {
		tool.Extra["runtimeId"] = "agy"
		name := cmp.Or(stdio.Text(tool.Extra["name"]), strings.TrimPrefix(tool.Title, "Run "))
		switch name {
		case "update_steps":
			tool.Extra["toolFormat"] = "plan.steps.v1"
		case "ask_question":
			tool.Extra["toolFormat"] = "question.draft.v1"
		}
		if agyNormalizeEditDiffBlocks(tool.Extra, out) {
			if content, ok := tool.Extra["content"].([]any); ok {
				tool.Content = content
				delete(tool.Extra, "content")
			}
		} else if (tool.Kind == "edit" || name == "edit_file" || name == "write_file") &&
			(tool.Status == "pending" || tool.Status == "in_progress") {
			tool.Extra["toolFormat"] = "patch.v1"
		}
		if tool.Kind == "read" || name == "read_file" {
			noticeText := cmp.Or(firstContentText(tool.Content), firstContentText(tool.Extra["content"]), stdio.Text(update["rawOutput"]))
			if mime := extractAGYImageNoticeMime(noticeText); mime != "" {
				tool.Extra["mediaMime"] = mime
			}
		}
		if len(out) > 0 {
			tool.RawOutput = out
		}
	} else {
		describeDSHTool(tool)
		setDSHToolOutput(tool, out)
	}
	if kind == protocol.ToolCall && tool.Status != "completed" && tool.Status != "failed" {
		parts := []string{tool.Title}
		input := stdio.Map(tool.RawInput)
		for _, key := range []string{"command", "workdir", "file_path", "sandbox_permissions", "justification"} {
			if value := stdio.Text(input[key]); value != "" {
				parts = append(parts, key+": "+value)
			}
		}
		connection.startTool(tool, strings.Join(parts, "\n"))
	}
	connection.sink.Emit(protocol.Event{Type: kind, Tool: tool})
}

func setDSHToolOutput(tool *protocol.Tool, out object) {
	if tool.Status == "completed" && (tool.Title == "bash" || tool.Title == "pwsh") {
		dshExit(tool, out)
	}
	if len(out) > 0 {
		tool.RawOutput = out
	}
}

// DSH reports a successful tool invocation even when its command failed.
// Only the final standalone marker of the shell result carries the exit code.
func dshExit(tool *protocol.Tool, out object) {
	if code, ok := out["exitCode"].(float64); ok {
		if code != 0 {
			tool.Status = "failed"
		}
		return
	}
	blocks := stdio.List(tool.Extra["content"])
	if len(blocks) == 0 {
		return
	}
	last := stdio.Map(stdio.Map(blocks[len(blocks)-1])["content"])
	text := stdio.Text(last["text"])
	separator := strings.LastIndexByte(text, '\n')
	if separator <= 0 {
		return
	}
	line := text[separator+1:]
	if value, ok := strings.CutPrefix(line, "[exit code: "); ok && strings.HasSuffix(value, "]") {
		code, err := strconv.Atoi(strings.TrimSuffix(value, "]"))
		if err == nil && code > 0 && code <= 255 {
			out["exitCode"], tool.Status = code, "failed"
		}
	} else if value, ok := strings.CutPrefix(line, "[killed by signal: "); ok && strings.HasPrefix(value, "SIG") && strings.HasSuffix(value, "]") {
		out["signal"], tool.Status = strings.TrimSuffix(value, "]"), "failed"
	}
}

// Project the same call header for live items and thread history. Only the
// invocation's own description belongs here, not approval prompts or a
// description of the tool from the MCP catalog.
func codexToolCall(item object) *protocol.Tool {
	name := stdio.Text(item["type"])
	kind := map[string]string{
		"commandExecution": "execute", "fileChange": "edit", "webSearch": "search",
		"mcpToolCall": "other", "dynamicToolCall": "other", "collabAgentToolCall": "other",
		"imageView": "read", "imageGeneration": "other", "sleep": "other",
	}[name]
	if kind == "" {
		return nil
	}
	tool := &protocol.Tool{
		ID:       stdio.Text(item["id"]),
		Kind:     kind,
		Status:   "in_progress",
		Title:    cmp.Or(stdio.Text(item["command"]), stdio.Text(item["tool"]), stdio.Text(item["query"]), name),
		RawInput: toolArguments(item["arguments"]),
		Extra:    object{"runtimeId": "codex"},
	}
	switch name {
	case "commandExecution":
		tool.Extra["toolFormat"] = "command.v1"
		tool.Extra["taskFold"] = true
		input := object{"command": item["command"], "cwd": item["cwd"]}
		description := cmp.Or(
			strings.TrimSpace(stdio.Text(item["description"])),
			strings.TrimSpace(stdio.Text(stdio.Map(tool.RawInput)["description"])),
		)
		if description != "" {
			input["description"] = description
		}
		tool.RawInput = input
	case "fileChange":
		tool.Extra["toolFormat"] = "patch.v1"
	case "collabAgentToolCall":
		tool.RawInput = fields(item, "tool", "prompt", "model", "reasoningEffort")
	case "imageView":
		tool.RawInput = fields(item, "path")
		if path := stdio.Text(item["path"]); path != "" {
			tool.Extra["locations"] = []object{{"path": path}}
		}
	case "imageGeneration":
		tool.RawInput = fields(item, "revisedPrompt", "transparentBackground")
	case "webSearch":
		tool.RawInput = fields(item, "query", "action")
	case "sleep":
		tool.RawInput = fields(item, "durationMs")
	}
	return tool
}

func codexToolStatus(item object) string {
	if item["status"] == "failed" || item["status"] == "declined" || item["success"] == false || item["failure"] != nil {
		return "failed"
	}
	return "completed"
}

func setCodexToolOutput(tool *protocol.Tool, item object, turnID string) {
	if item["type"] == "imageGeneration" {
		// Generated images occupy slot zero. Live items and older projections
		// carry the full result instead of an imageRef. Keep only its address.
		if turnID != "" && tool.ID != "" && item["status"] == "completed" && codexToolStatus(item) == "completed" {
			ref := object{"turnId": turnID, "itemId": tool.ID, "index": 0}
			if key := stdio.Text(stdio.Map(item["imageRef"])["sourceKey"]); key != "" {
				ref["sourceKey"] = key
			}
			tool.Extra["generatedImage"] = ref
		}
		tool.RawOutput = fields(item, "savedPath", "imageMetadata", "failure")
		return
	}
	for _, key := range []string{"aggregatedOutput", "changes", "result", "error", "contentItems", "results"} {
		if item[key] != nil {
			tool.RawOutput = item[key]
			return
		}
	}
}

func (connection *peer) codexTool(item object, completed bool, turnID string) {
	tool := codexToolCall(item)
	if tool == nil {
		return
	}
	out := object{}
	approval := codexToolDetails(tool, item, completed, turnID, out)
	event := protocol.Event{Type: protocol.ToolCall, Tool: tool}
	if !completed {
		connection.startTool(tool, approval)
	} else {
		event.Type = protocol.ToolUpdate
		connection.updateTool(tool, out)
		if len(out) > 0 {
			tool.RawOutput = out
		}
	}
	connection.sink.Emit(event)
}

func codexToolDetails(tool *protocol.Tool, item object, completed bool, turnID string, out object) string {
	approval := ""
	switch tool.Kind {
	case "execute":
		approval = stdio.Text(item["command"])
		if completed && stdio.Map(tool.RawInput)["description"] == nil {
			tool.RawInput = nil
		}
		if text, ok := item["aggregatedOutput"].(string); ok && completed {
			tool.Content = toolText(text)
		}
		if item["exitCode"] != nil {
			out["exitCode"] = item["exitCode"]
		}
	case "edit":
		approval = codexPatch(tool, stdio.List(item["changes"]), out, completed)
	default:
		if completed {
			setCodexToolOutput(tool, item, turnID)
		}
	}
	if completed {
		tool.Status = codexToolStatus(item)
		if item["status"] == "declined" {
			out["declined"] = true
		}
		if (tool.Kind == "execute" || tool.Kind == "edit") && item["durationMs"] != nil {
			out["durationMs"] = item["durationMs"]
		}
	}
	return approval
}

// Codex sends a complete body for adds/deletes and unified hunks for updates.
// Keep each file's path, including spaces, on its own patch header line.
func codexPatch(tool *protocol.Tool, changes []any, out object, completed bool) string {
	var patch strings.Builder
	var paths []string
	var locations []object
	added, deleted := 0, 0
	for _, raw := range changes {
		change := stdio.Map(raw)
		path := stdio.Text(change["path"])
		if path == "" {
			continue
		}
		locations = append(locations, object{"path": path})
		kind := stdio.Map(change["kind"])
		move := stdio.Text(kind["move_path"])
		if move != "" {
			paths = append(paths, path+" → "+move)
			locations = append(locations, object{"path": move})
		} else {
			paths = append(paths, path)
		}
		if !completed {
			continue
		}
		diff := stdio.Text(change["diff"])
		switch kind["type"] {
		case "add", "delete":
			count := strings.Count(diff, "\n")
			if diff != "" && !strings.HasSuffix(diff, "\n") {
				count++
			}
			prefix := "+"
			if kind["type"] == "add" {
				added += count
				fmt.Fprintf(&patch, "--- /dev/null\n+++ %s\n@@ -0,0 +1,%d @@\n", path, count)
			} else {
				deleted += count
				prefix = "-"
				fmt.Fprintf(&patch, "--- %s\n+++ /dev/null\n@@ -1,%d +0,0 @@\n", path, count)
			}
			for line := range strings.Lines(diff) {
				patch.WriteString(prefix)
				patch.WriteString(line)
			}
		default:
			if move == "" {
				move = path
			}
			fmt.Fprintf(&patch, "--- %s\n+++ %s\n", path, move)
			for line := range strings.Lines(diff) {
				switch line[0] {
				case '+':
					added++
				case '-':
					deleted++
				}
			}
			patch.WriteString(diff)
		}
		if diff != "" && !strings.HasSuffix(diff, "\n") {
			patch.WriteByte('\n')
		}
	}
	if len(paths) == 0 {
		return ""
	}
	tool.Extra["toolFormat"] = "patch.v1"
	tool.Extra["locations"] = locations
	tool.RawInput = object{"path": locations[0]["path"]}
	out["fileCount"] = len(paths)
	if !completed {
		// The initial event precedes approval and carries no patch body.
		tool.RawOutput = object{"fileCount": len(paths)}
	}
	if completed {
		tool.Content = toolText(patch.String())
		out["insertions"], out["deletions"] = added, deleted
	}
	if len(paths) > 1 {
		return fmt.Sprintf("%d 个文件\n%s", len(paths), strings.Join(paths, "\n"))
	}
	return paths[0]
}
