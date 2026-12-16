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
}

func (r *archiveReplay) add(stamp int64, update object) object {
	meta := object{"agentTimestampMs": float64(stamp), "turnStartMs": float64(r.start), "streamStartMs": float64(r.start), "promptId": r.prompt}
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

func (r *archiveReplay) finish(stamp int64, status string, message string) {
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
	update := object{"sessionUpdate": "turn_completed", "stop_reason": reason, "prompt_id": r.prompt, "elapsed_ms": max(0, stamp-r.start)}
	if message != "" {
		update["agent_result"] = message
	}
	r.add(stamp, update)
}

func (r *archiveReplay) dshEvents(events []any) {
	var hasUser bool
	var command string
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
				r.content(stamp, "agent_message_chunk", stdio.Map(part), "", false)
			}
			if usage := harnessUsageDelta(stdio.Map(e["usage"])); usage != nil {
				r.add(stamp, object{"sessionUpdate": "usage_update", "modelId": e["model"], "usage": usage})
			}
		case "tool/call":
			tool := protocol.Tool{ID: id, Title: stdio.Text(e["name"]), Kind: "other", Status: "in_progress",
				RawInput: toolArguments(e["args"]), Extra: object{}}
			describeDSHTool(&tool)
			r.add(stamp, tool.Update(protocol.ToolCall))
		case "tool/result":
			tool := protocol.Tool{ID: id, Status: "completed"}
			if e["error"] == true {
				tool.Status = "failed"
			}
			var blocks []object
			for _, part := range stdio.List(e["content"]) {
				blocks = append(blocks, object{"type": "content", "content": part})
			}
			tool.Content = blocks
			r.add(stamp, tool.Update(protocol.ToolUpdate))
		case "turn/end":
			r.finish(stamp, stdio.Text(e["reason"]), "")
		case "command/run":
			if r.start != 0 && hasUser {
				continue
			}
			r.prompt, r.start, command = id, stamp, id
			text := strings.TrimSpace("/" + stdio.Text(e["name"]) + " " + stdio.Text(e["args"]))
			r.content(stamp, "user_message_chunk", archiveText(text), "", false)
		case "command/done":
			if command == "" || id != command || r.prompt != command {
				continue
			}
			r.content(stamp, "agent_message_chunk", archiveText(stdio.Text(e["text"])), "", false)
			r.finish(stamp, stdio.Text(e["reason"]), "")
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
		r.start = cmp.Or(number(turn["startedAt"])*1000, created)
		end := cmp.Or(number(turn["completedAt"])*1000, r.start+number(turn["durationMs"]))
		hasUser := false
		var review string
		var answered bool
		for _, raw := range stdio.List(turn["items"]) {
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
				for _, summary := range stdio.List(item["summary"]) {
					r.content(stamp, "agent_thought_chunk", archiveText(stdio.Text(summary)), "", false)
				}
			case "exitedReviewMode":
				review = stdio.Text(item["review"])
			case "contextCompaction":
				r.add(stamp, object{"sessionUpdate": string(protocol.CompactCompleted)})
			default:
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
		r.finish(end, stdio.Text(turn["status"]), stdio.Text(stdio.Map(turn["error"])["message"]))
	}
}

func (r *archiveReplay) codexTool(stamp int64, item object) {
	name := stdio.Text(item["type"])
	kind := map[string]string{"commandExecution": "execute", "fileChange": "edit", "webSearch": "search", "mcpToolCall": "other", "dynamicToolCall": "other", "collabAgentToolCall": "other", "imageView": "read", "imageGeneration": "other"}[name]
	if kind == "" {
		return
	}
	tool := codexToolCall(item, kind)
	r.add(stamp, tool.Update(protocol.ToolCall))
	if item["status"] == "inProgress" {
		return
	}
	tool.Status = "completed"
	if item["status"] == "failed" || item["status"] == "declined" || item["success"] == false {
		tool.Status = "failed"
	}
	tool.RawInput = nil
	for _, key := range []string{"aggregatedOutput", "changes", "result", "error", "contentItems"} {
		if item[key] != nil {
			tool.RawOutput = item[key]
			break
		}
	}
	r.add(cmp.Or(number(item["completedAtMs"]), stamp), tool.Update(protocol.ToolUpdate))
}
