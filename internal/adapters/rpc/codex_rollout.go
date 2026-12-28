package rpc

import (
	"context"
	"encoding/json"
	"io"
	"maps"
	"slices"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// A rollout can repeat session_meta. Each occurrence must still belong
// to the requested thread and workspace.
func matchesCodexSession(thread object, id, cwd string) bool {
	return id != "" && id == thread["id"] && protocol.SameWorkspace(cwd, stdio.Text(thread["cwd"]))
}

// Older or not-yet-projected threads have only a rollout. Follow committed
// event_msg records, never response_item messages (which include prompts
// injected by the runtime and would duplicate visible user messages).
func codexRolloutTurns(ctx context.Context, thread object, turns []object) ([]object, error) {
	file, closeFile, err := codexRollout(thread)
	if err != nil {
		return nil, err
	}
	defer closeFile()
	var limited *io.LimitedReader
	if limit, ok := thread["endOffset"].(int64); ok {
		limited = &io.LimitedReader{R: file, N: limit}
		file = limited
	}
	var turn object
	var images rolloutImages
	var header, explicit bool
	start := func(id, stamp any) {
		turn = object{"id": id, "startedAt": stamp, "status": "interrupted", "items": []any{}}
		turns = append(turns, turn)
	}
	err = scanLog(ctx, file, func(line []byte) error {
		var row struct {
			Type    string
			Payload object
		}
		if err := json.Unmarshal(line, &row); err != nil {
			return err
		}
		p := row.Payload
		if row.Type == "session_meta" {
			if !matchesCodexSession(thread, stdio.Text(p["id"]), stdio.Text(p["cwd"])) {
				return protocol.ErrConflict
			}
			header = true
			return nil
		}
		if !header {
			return protocol.ErrConflict
		}
		sameTurn := (p["thread_id"] == nil || p["thread_id"] == thread["id"]) &&
			(turn == nil || p["turn_id"] == nil || p["turn_id"] == turn["id"])
		if row.Type == "response_item" && sameTurn {
			images.response(p)
		}
		if row.Type != "event_msg" {
			return nil
		}
		var item object
		switch p["type"] {
		case "task_started", "turn_started":
			images = rolloutImages{}
			start(p["turn_id"], p["started_at"])
			explicit = true
		case "thread_rolled_back":
			images = rolloutImages{}
			count := min(len(turns), max(0, int(number(p["num_turns"]))))
			turns = turns[:len(turns)-count]
			turn = nil
		case "task_complete", "turn_complete", "turn_completed", "turn_aborted":
			images = rolloutImages{}
			if turn == nil {
				return nil
			}
			if p["type"] != "turn_aborted" {
				turn["status"] = "completed"
			}
			turn["completedAt"], turn["durationMs"] = p["completed_at"], p["duration_ms"]
			turn = nil
		case "user_message":
			if turn != nil && !explicit {
				turn = nil
			}
			blocks := []any{archiveText(stdio.Text(p["message"]))}
			for _, url := range stdio.List(p["images"]) {
				blocks = append(blocks, object{"type": "image", "url": url})
			}
			for _, path := range stdio.List(p["local_images"]) {
				blocks = append(blocks, object{"type": "localImage", "path": path})
			}
			item = object{"type": "userMessage", "content": blocks}
		case "agent_message":
			item = object{"type": "agentMessage", "text": p["message"]}
		case "agent_reasoning":
			item = object{"type": "reasoning", "summary": []any{p["text"]}}
		case "context_compacted":
			item = object{"type": "contextCompaction"}
		case "exec_command_end":
			item = rolloutItem(object{"type": "CommandExecution", "id": p["call_id"], "command": p["command"], "source": p["source"],
				"cwd": p["cwd"], "aggregated_output": p["aggregated_output"], "status": p["status"]})
		case "item_completed":
			item = rolloutItem(stdio.Map(p["item"]))
			if item["type"] == "imageView" && sameTurn {
				images.view(stdio.Text(item["id"]), item)
			}
			if item != nil {
				item["startedAtMs"], item["completedAtMs"] = p["started_at_ms"], p["completed_at_ms"]
			}
		}
		if item != nil {
			if turn == nil {
				start(p["turn_id"], nil)
				explicit = false
				turn["status"] = "completed"
			}
			items := turn["items"].([]any)
			if len(items) > 0 {
				prev := stdio.Map(items[len(items)-1])
				if prev["type"] == item["type"] && (prev["id"] == nil) != (item["id"] == nil) && sameRolloutMessage(prev, item) {
					// Transitional logs can pair a legacy message with item_completed.
					if item["id"] != nil {
						items[len(items)-1] = item
					}
					return nil
				}
			}
			turn["items"] = append(items, item)
		}
		return nil
	})
	if err == nil && (!header || limited != nil && limited.N != 0) {
		return nil, protocol.ErrConflict
	}
	return turns, err
}

func sameRolloutMessage(left, right object) bool {
	switch left["type"] {
	case "agentMessage":
		return stdio.Text(left["text"]) == stdio.Text(right["text"])
	case "userMessage":
		a, b := stdio.List(left["content"]), stdio.List(right["content"])
		return len(a) == 1 && len(b) == 1 && stdio.Text(stdio.Map(a[0])["text"]) == stdio.Text(stdio.Map(b[0])["text"])
	}
	return false
}

func rolloutItem(item object) object {
	kind := stdio.Text(item["type"])
	if kind == "" {
		return nil
	}
	item["type"] = strings.ToLower(kind[:1]) + kind[1:]
	switch kind {
	case "FileChange", "fileChange":
		// Raw rollouts key changes by path. The projected app-server item
		// already carries an ordered array in the shape codexPatch expects.
		if changes := stdio.Map(item["changes"]); changes != nil {
			files := make([]any, 0, len(changes))
			for _, path := range slices.Sorted(maps.Keys(changes)) {
				change := stdio.Map(changes[path])
				kind := object{"type": change["type"]}
				diff := change["unified_diff"]
				switch change["type"] {
				case "add", "delete":
					diff = change["content"]
				case "update":
					kind["move_path"] = change["move_path"]
				default:
					continue
				}
				files = append(files, object{"path": path, "kind": kind, "diff": diff})
			}
			item["changes"] = files
		}
	case "CollabAgentToolCall":
		if item["tool"] == "spawn_agent" {
			item["tool"] = "spawnAgent"
			item["senderThreadId"] = item["sender_thread_id"]
			item["receiverThreadIds"] = item["receiver_thread_ids"]
		}
	case "Extension":
		if item["kind"] == "image_gen.generation" {
			item["type"] = "imageGeneration"
		}
	case "AgentMessage":
		var text strings.Builder
		for _, block := range stdio.List(item["content"]) {
			text.WriteString(stdio.Text(stdio.Map(block)["text"]))
		}
		item["text"] = text.String()
	case "Reasoning":
		item["summary"] = item["summary_text"]
	case "CommandExecution":
		item["aggregatedOutput"] = item["aggregated_output"]
		if args := stdio.List(item["command"]); len(args) > 0 {
			parts := make([]string, len(args))
			for i, arg := range args {
				parts[i] = stdio.Text(arg)
			}
			if len(parts) == 3 && (parts[1] == "-lc" || parts[1] == "-c" || strings.EqualFold(parts[1], "-command")) {
				item["shellInput"] = parts[2]
			}
			item["command"] = strings.Join(parts, " ")
		}
	}
	return item
}
