package hub

import (
	"cmp"
	"encoding/json"
	"strings"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Keep the sequence placeholder silent for transcript consumers. Only the
// sidebar needs the transition and the ID matching a later completion.
// Never copy titles (which may be whole commands), arguments or output.
func trimmedActivity(ev capri.Event, seq uint64) []byte {
	sid := eventSessionID(ev)
	out := struct {
		Type       string `json:"type"`
		SessionID  string `json:"sessionId"`
		Seq        uint64 `json:"seq"`
		Activity   string `json:"activity"`
		ActivityID string `json:"activityId,omitempty"`
		ToolKind   string `json:"toolKind,omitempty"`
	}{Type: "trimmed", SessionID: sid, Seq: seq, Activity: "none"}
	kind, _ := ev["type"].(string)
	if ev["msgSeq"] != nil {
		kind = "" // Replayed events must not change a live indicator.
	}
	switch kind {
	case "chunk", "image":
		if text, _ := ev["text"].(string); ev["role"] != "user" && (kind == "image" || text != "") {
			out.Activity = "replying"
		}
	case "thought":
		out.ActivityID, _ = ev["thoughtId"].(string)
		if text, _ := ev["text"].(string); text != "" {
			out.Activity = "thinking"
		} else if out.ActivityID != "" {
			out.Activity = "thought_end"
		}
	case "tool_call", "tool_call_update":
		key := "toolCall"
		if kind == "tool_call_update" {
			key = "toolCallUpdate"
		}
		call, _ := ev[key].(map[string]any)
		id, _ := call["toolCallId"].(string)
		snake, _ := call["tool_call_id"].(string)
		fallback, _ := call["id"].(string)
		out.ActivityID = cmp.Or(id, snake, fallback)
		status, _ := call["status"].(string)
		switch {
		case status != "" && status != "pending" && status != "in_progress":
			out.Activity = "tool_end"
		case call != nil && (key == "toolCall" || status != ""):
			out.Activity = "tool"
			out.ToolKind = toolActivityKind(call)
		}
	}
	raw, _ := json.Marshal(out) // Only strings and a uint64.
	return raw
}

func toolActivityKind(call map[string]any) string {
	input, _ := call["rawInput"].(map[string]any)
	title, _ := call["title"].(string)
	title = strings.TrimSpace(title)
	switch input["variant"] {
	case "Task", "SpawnSubagent", "spawn_subagent":
		return "subagent"
	case "WaitTasks", "TaskOutput":
		return "waiting"
	case "KillTask":
		return "tool"
	}
	switch title {
	case "task", "Task", "spawn_subagent", "spawnAgent":
		return "subagent"
	case "Await", "AwaitShell", "get_command_or_subagent_output", "get_task_output", "get_task_or_subagent_output",
		"wait_commands_or_subagents", "wait_tasks", "wait_tasks_or_subagents":
		return "waiting"
	case "":
		return "" // A progress-only update inherits the kind from the start.
	}
	name, _, _ := strings.Cut(title, " ")
	switch strings.ToLower(strings.TrimSuffix(name, ":")) {
	case "wait", "sleep", "waitagent", "waitforagent", "wait_agent", "wait_for_agent":
		return "waiting"
	}
	if strings.HasPrefix(title, "Await:") || strings.HasPrefix(title, "Get task output") || strings.HasPrefix(title, "Get command output") {
		return "waiting"
	}
	return "tool"
}
