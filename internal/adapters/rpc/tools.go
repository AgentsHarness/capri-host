package rpc

import (
	"fmt"
	"maps"
	"strconv"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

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

func (connection *peer) dshTool(update object) {
	tool := &protocol.Tool{
		ID: stdio.Text(update["toolCallId"]), Kind: stdio.Text(update["kind"]),
		Title: stdio.Text(update["title"]), Status: stdio.Text(update["status"]),
		Extra: maps.Clone(update),
	}
	tool.Extra["runtimeId"] = "dsh"
	kind := protocol.Kind(stdio.Text(update["sessionUpdate"]))
	if kind == protocol.ToolCall {
		switch tool.Title {
		case "bash", "pwsh":
			tool.Kind = "execute"
		case "write", "edit", "read":
			tool.Kind = tool.Title
		}
		parts := []string{tool.Title}
		input := stdio.Map(update["rawInput"])
		for _, key := range []string{"command", "workdir", "file_path", "sandbox_permissions", "justification"} {
			if value := stdio.Text(input[key]); value != "" {
				parts = append(parts, key+": "+value)
			}
		}
		connection.startTool(tool, strings.Join(parts, "\n"))
	}
	out := object{}
	maps.Copy(out, stdio.Map(update["rawOutput"]))
	connection.updateTool(tool, out)
	switch tool.Kind {
	case "write", "edit", "read":
		tool.Extra["toolFormat"] = "dsh.file.v1"
	case "execute":
		tool.Extra["toolFormat"] = "command.v1"
		if tool.Status == "completed" && tool.Title == "bash" {
			dshExit(tool, out)
		}
	}
	if len(out) > 0 {
		tool.RawOutput = out
	}
	connection.sink.Emit(protocol.Event{Type: kind, Tool: tool})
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

func (connection *peer) codexTool(item object, completed bool) {
	title := stdio.Text(item["type"])
	kind := map[string]string{"commandExecution": "execute", "fileChange": "edit", "mcpToolCall": "other", "webSearch": "search", "dynamicToolCall": "other"}[title]
	if kind == "" {
		return
	}
	tool := &protocol.Tool{ID: stdio.Text(item["id"]), Kind: kind, Title: title, Status: "in_progress", Extra: object{"runtimeId": "codex"}}
	out := object{}
	approval := ""
	switch kind {
	case "execute":
		tool.Extra["toolFormat"] = "command.v1"
		command := stdio.Text(item["command"])
		if command != "" {
			tool.Title = command
			approval = command
			if !completed {
				tool.RawInput = object{"command": command, "cwd": item["cwd"]}
			}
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
			tool.RawOutput = item["aggregatedOutput"]
		}
	}
	event := protocol.Event{Type: protocol.ToolCall, Tool: tool}
	if !completed {
		connection.startTool(tool, approval)
	} else {
		event.Type = protocol.ToolUpdate
		tool.Status = "completed"
		if item["status"] == "declined" {
			out["declined"] = true
		}
		if item["status"] == "failed" || item["status"] == "declined" {
			tool.Status = "failed"
		}
		if (kind == "execute" || kind == "edit") && item["durationMs"] != nil {
			out["durationMs"] = item["durationMs"]
		}
		connection.updateTool(tool, out)
		if len(out) > 0 {
			tool.RawOutput = out
		}
	}
	connection.sink.Emit(event)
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
		paths = append(paths, path)
		locations = append(locations, object{"path": path})
		kind := stdio.Map(change["kind"])
		move := stdio.Text(kind["move_path"])
		if move != "" {
			paths = append(paths, move)
			locations = append(locations, object{"path": move})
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
	tool.RawInput = object{"path": paths[0]}
	if completed {
		tool.Content = toolText(patch.String())
		out["insertions"], out["deletions"] = added, deleted
	}
	return strings.Join(paths, "\n")
}
