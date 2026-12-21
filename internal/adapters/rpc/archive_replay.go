package rpc

import (
	"cmp"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// Project both providers into the same envelopes as a live Host turn. Only
// user-visible content is mapped. Provider-internal prompts stay out of it.
type archiveReplay struct {
	source        protocol.HistorySource
	rows          []object
	prompt        string
	start         int64
	lastAssistant object
	anchor        string
	permission    string
	childResults  func() map[string]codexArchivedChild
}

func (r *archiveReplay) add(stamp int64, update object) object {
	return r.addWithSpan(stamp, update, protocol.ThoughtSpan{})
}

func (r *archiveReplay) addWithSpan(stamp int64, update object, span protocol.ThoughtSpan) object {
	meta := object{"agentTimestampMs": float64(stamp), "turnStartMs": float64(r.start), "streamStartMs": float64(r.start), "promptId": r.prompt}
	if update["sessionUpdate"] == "user_message_chunk" && r.permission != "" {
		meta["permission"] = r.permission
	}
	span.Attach(meta)
	row := object{"timestamp": float64(stamp), "method": "session/update", "params": object{"sessionId": r.source.ID, "update": update, "_meta": meta}}
	r.rows = append(r.rows, row)
	return row
}

func (r *archiveReplay) content(stamp int64, kind string, block object, anchor string, interjection bool) {
	if block == nil {
		return
	}
	if block["type"] == "text" && stdio.Text(block["text"]) == "" {
		return
	}
	update := object{"sessionUpdate": kind, "content": block}
	if interjection {
		update["_meta"] = object{"isInterjection": true}
	}
	row := r.add(stamp, update)
	if anchor != "" && !interjection {
		r.anchor = branchEntryID(r.source.NativeID, anchor)
	}
	if kind == "agent_message_chunk" {
		r.lastAssistant = row
	}
}

func archiveText(text string) object { return object{"type": "text", "text": text} }

func (r *archiveReplay) shellInput(stamp int64, command string) {
	block := archiveText(command)
	block["_meta"] = object{"bash_command": command}
	r.content(stamp, "user_message_chunk", block, "", false)
}

func (r *archiveReplay) finish(stamp, durationMs int64, status string, message string) {
	if r.lastAssistant != nil && r.anchor != "" && status != "inProgress" {
		r.lastAssistant["branchEntryId"] = r.anchor
	}
	r.lastAssistant = nil
	r.anchor = ""
	reason := "end_turn"
	switch status {
	case "interrupted", "aborted", "cancelled":
		reason = "cancelled"
	case "failed", "error", "blocked":
		reason = "error"
	case "max-tokens":
		reason = "max_tokens"
	case "inProgress":
		return
	}
	update := object{"sessionUpdate": "turn_completed", "stop_reason": reason, "prompt_id": r.prompt, "elapsed_ms": durationMs}
	if message != "" {
		update["agent_result"] = message
	}
	r.add(stamp, update)
}

func (r *archiveReplay) dshEvents(events []any) {
	var hasUser, shell bool
	var command string
	toolNames := make(map[string]string)
	for _, v := range events {
		e := stdio.Map(v)
		stamp, id := number(e["time"]), stdio.Text(e["id"])
		switch e["type"] {
		case "turn/start":
			r.start = stamp
			r.prompt = fmt.Sprint(e["turn"])
			hasUser = false
		case "user/message":
			if !hasUser && id != "" {
				r.prompt = id
			}
			for _, part := range stdio.List(e["content"]) {
				r.content(stamp, "user_message_chunk", stdio.Map(part), id, hasUser)
			}
			hasUser = true
		case "assistant/message":
			for _, part := range stdio.List(e["content"]) {
				block := stdio.Map(part)
				if block["type"] == "reasoning" {
					span, _ := block["span"].(protocol.ThoughtSpan)
					r.addWithSpan(stamp, object{"sessionUpdate": "agent_thought_chunk", "content": archiveText(stdio.Text(block["text"]))}, span)
					continue
				}
				r.content(stamp, "agent_message_chunk", block, "", false)
			}
			if usage := harnessUsageDelta(stdio.Map(e["usage"])); usage != nil {
				r.add(stamp, object{"sessionUpdate": "usage_update", "modelId": e["model"], "usage": usage})
			}
		case "tool/call":
			tool := protocol.Tool{ID: id, Title: stdio.Text(e["name"]), Kind: "other", Status: "in_progress",
				RawInput: toolArguments(e["args"]), Extra: object{}}
			toolNames[id] = tool.Title
			describeDSHTool(&tool)
			r.add(stamp, tool.Update(protocol.ToolCall))
		case "tool/result":
			tool := protocol.Tool{ID: id, Title: toolNames[id], Status: "completed", Extra: object{}}
			delete(toolNames, id)
			describeDSHTool(&tool)
			out := object{}
			if e["error"] == true {
				tool.Status = "failed"
			}
			var blocks []any
			for _, part := range stdio.List(e["content"]) {
				if tool.Status == "failed" && strings.HasPrefix(stdio.Text(stdio.Map(part)["text"]), "Error: the user rejected escalating this command") {
					out["declined"] = true
				}
				blocks = append(blocks, object{"type": "content", "content": part})
			}
			tool.Extra["content"] = blocks
			setDSHToolOutput(&tool, out)
			r.add(stamp, tool.Update(protocol.ToolUpdate))
		case "turn/end":
			r.finish(stamp, max(0, stamp-r.start), stdio.Text(e["reason"]), stdio.Text(e["message"]))
		case "command/run":
			if r.start != 0 && hasUser {
				continue
			}
			r.prompt, r.start, command = id, stamp, id
			input := stdio.Text(e["shell"])
			shell = input != ""
			if shell {
				r.shellInput(stamp, input)
				tool := protocol.Tool{ID: id, Title: "bash", Status: "in_progress", Extra: object{},
					RawInput: object{"command": input, "description": "执行用户输入的命令"}}
				describeDSHTool(&tool)
				r.add(stamp, tool.Update(protocol.ToolCall))
				continue
			}
			text := strings.TrimSpace("/" + stdio.Text(e["name"]) + " " + stdio.Text(e["args"]))
			r.content(stamp, "user_message_chunk", archiveText(text), "", false)
		case "command/done":
			if command == "" || id != command || r.prompt != command {
				continue
			}
			if shell {
				tool := protocol.Tool{ID: id, Status: "completed", Content: toolText(stdio.Text(e["text"]))}
				if e["reason"] == "error" {
					tool.Status = "failed"
				}
				r.add(stamp, tool.Update(protocol.ToolUpdate))
			} else {
				r.content(stamp, "agent_message_chunk", archiveText(stdio.Text(e["text"])), "", false)
			}
			r.finish(stamp, max(0, stamp-r.start), stdio.Text(e["reason"]), "")
			command = ""
		}
		if e["type"] == "turn/end" {
			hasUser = false
			r.start = 0
		}
	}
}

func codexUserBlock(block object) object {
	switch block["type"] {
	case "text":
		return archiveText(stdio.Text(block["text"]))
	case "image":
		typ, data, ok := strings.Cut(stdio.Text(block["url"]), ";base64,")
		switch typ {
		case "data:image/png", "data:image/jpeg", "data:image/gif", "data:image/webp":
			if ok && data != "" {
				return object{"type": "image", "mimeType": strings.TrimPrefix(typ, "data:"), "data": data}
			}
		}
		return archiveText("[图片]")
	case "localImage", "localAudio":
		return archiveText("[" + filepath.Base(stdio.Text(block["path"])) + "]")
	case "audio":
		return archiveText("[音频]")
	case "skill":
		return archiveText("$" + stdio.Text(block["name"]))
	case "mention":
		return archiveText("@" + stdio.Text(block["name"]))
	}
	return nil
}

func (r *archiveReplay) codexEvents(turns []object, created int64) {
	for i, turn := range turns {
		r.prompt = stdio.Text(turn["id"])
		r.permission = stdio.Text(turn["archivePermission"])
		start := number(turn["startedAt"]) * 1000
		r.start = cmp.Or(start, created)
		// The native duration keeps millisecond precision. A thread's creation
		// time is useful for ordering legacy rows, but cannot time a turn.
		duration := number(turn["durationMs"])
		end := cmp.Or(number(turn["completedAt"])*1000, r.start+duration)
		if duration <= 0 && start > 0 {
			duration = max(0, end-start)
		}
		hasUser := false
		var review string
		var answered bool
		for index, raw := range stdio.List(turn["items"]) {
			item := stdio.Map(raw)
			stamp := cmp.Or(number(item["startedAtMs"]), r.start)
			switch item["type"] {
			case "userMessage":
				for _, part := range stdio.List(item["content"]) {
					r.content(stamp, "user_message_chunk", codexUserBlock(stdio.Map(part)), r.prompt, hasUser)
				}
				hasUser = true
			case "agentMessage", "plan":
				if item["type"] == "agentMessage" && stdio.Text(item["text"]) != "" {
					answered = true
				}
				r.content(stamp, "agent_message_chunk", archiveText(stdio.Text(item["text"])), "", false)
			case "reasoning":
				span := protocol.ThoughtSpan{
					ID:      cmp.Or(stdio.Text(item["id"]), fmt.Sprintf("%s:reasoning:%d", r.prompt, index)),
					StartMs: number(item["startedAtMs"]), EndMs: number(item["completedAtMs"]),
				}
				for _, summary := range stdio.List(item["summary"]) {
					if text := stdio.Text(summary); text != "" {
						r.addWithSpan(stamp, object{"sessionUpdate": "agent_thought_chunk", "content": archiveText(text)}, span)
					}
				}
			case "exitedReviewMode":
				review = stdio.Text(item["review"])
			case "contextCompaction":
				r.add(stamp, object{"sessionUpdate": string(protocol.CompactCompleted)})
			default:
				if !hasUser && item["type"] == "commandExecution" && (item["source"] == "userShell" || item["source"] == "user_shell") {
					// Projected commands include a shell wrapper. The single
					// parsed action or original argv preserves the typed text.
					input := stdio.Text(item["shellInput"])
					if actions := stdio.List(item["commandActions"]); len(actions) == 1 {
						input = stdio.Text(stdio.Map(actions[0])["command"])
					}
					r.shellInput(stamp, cmp.Or(input, stdio.Text(item["command"])))
					hasUser = true
				}
				r.codexTool(stamp, item)
			}
		}
		if !answered && review != "" {
			r.content(end, "agent_message_chunk", archiveText(review), "", false)
		}
		usage, _ := turn["archiveUsage"].([]protocol.UsageDelta)
		for _, delta := range usage {
			r.add(end, object{"sessionUpdate": "usage_update", "modelId": turn["archiveModel"], "usage": delta})
		}
		if turn["archiveUsageIncomplete"] == true {
			r.add(end, object{"sessionUpdate": "usage_update", "incomplete": true})
		}
		// A separate app-server reports another writer's unfinished tail as
		// interrupted with no end or duration. Seal the snapshot for browsing
		// without attributing a cancellation or a live turn to this Host.
		if i == len(turns)-1 && turn["status"] == "interrupted" && turn["completedAt"] == nil && turn["durationMs"] == nil {
			r.add(end, object{"sessionUpdate": "turn_completed", "stop_reason": "incomplete", "prompt_id": r.prompt})
			return
		}
		r.finish(end, duration, stdio.Text(turn["status"]), stdio.Text(stdio.Map(turn["error"])["message"]))
	}
}

func (r *archiveReplay) codexTool(stamp int64, item object) {
	tool := codexToolCall(item)
	if tool == nil {
		return
	}
	out := object{}
	codexToolDetails(tool, item, false, r.prompt, out)
	r.add(stamp, tool.Update(protocol.ToolCall))
	if item["status"] == "inProgress" {
		return
	}
	codexToolDetails(tool, item, true, r.prompt, out)
	if len(out) > 0 {
		tool.RawOutput = out
	}
	r.add(cmp.Or(number(item["completedAtMs"]), stamp), tool.Update(protocol.ToolUpdate))
	if r.childResults == nil || item["type"] != "collabAgentToolCall" || item["tool"] != "spawnAgent" ||
		item["status"] != "completed" || item["senderThreadId"] != r.source.NativeID {
		return
	}
	results := r.childResults()
	for _, receiver := range stdio.List(item["receiverThreadIds"]) {
		id := stdio.Text(receiver)
		child, ok := results[id]
		if !ok {
			continue
		}
		delete(results, id)
		r.add(stamp, object{"sessionUpdate": "subagent_spawned", "parentSessionId": r.source.ID, "subagentId": id,
			"description": child.name, "taskPreview": protocol.BranchPreview(stdio.Text(item["prompt"]))})
		r.add(child.ended, object{"sessionUpdate": "subagent_finished", "parentSessionId": r.source.ID, "subagentId": id,
			"status": child.status, "output": child.output})
	}
}
