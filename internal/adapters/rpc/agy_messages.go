package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

type agyMessage struct {
	Sender, Recipient, Content string
	Timestamp                  time.Time
	SourceMetadata             struct {
		Tool struct {
			ConversationID string
			ToolCall       struct{ ID, Name string }
		}
	}
}

func agyMessages(ctx context.Context, root *os.Root, recipient string, visit func(agyMessage)) {
	dir, err := root.Open("messages")
	if err != nil {
		return
	}
	defer dir.Close()
	entries, _ := dir.ReadDir(4096)
	for _, entry := range entries {
		if ctx.Err() != nil {
			return
		}
		name := entry.Name()
		id, ok := strings.CutSuffix(name, ".json")
		if !ok || !agyConversationID.MatchString(id) {
			continue
		}
		data, _, err := agyRead(root, "messages/"+name, 2<<20)
		var msg agyMessage
		if err == nil && json.Unmarshal(data, &msg) == nil && msg.Recipient == recipient {
			visit(msg)
		}
	}
}

// Child IDs come from the validated parent relation in the summary DB.
// Read only the initial assignment and counters, never model reasoning.
func (a *agyActivity) childDetails(ctx context.Context, c *agyChild) string {
	name := "subagents/" + c.SubagentID + ".json"
	var descriptor struct {
		ConversationID     string
		SubagentDescriptor struct{ Role string }
	}
	if data, _, err := agyRead(a.root, name, 64<<10); err == nil && json.Unmarshal(data, &descriptor) == nil && descriptor.ConversationID == c.SubagentID {
		c.Description = descriptor.SubagentDescriptor.Role
		if info, err := a.root.Stat(name); err == nil {
			c.StartedAtEpochMs = info.ModTime().UnixMilli()

		}
	}
	root, err := os.OpenRoot(filepath.Join(a.brain, c.SubagentID, ".system_generated"))
	if err != nil {
		return ""
	}
	defer root.Close()
	var callID string
	agyMessages(ctx, root, c.SubagentID, func(msg agyMessage) {
		tool := msg.SourceMetadata.Tool
		if msg.Sender == a.src.NativeID && tool.ConversationID == a.src.NativeID && tool.ToolCall.Name == "invoke_subagent" {
			callID = tool.ToolCall.ID
			c.TaskPreview = protocol.BranchPreview(msg.Content)
			if !msg.Timestamp.IsZero() {
				c.StartedAtEpochMs = msg.Timestamp.UnixMilli()
			}
		}
	})
	if c.status != "" && c.StartedAtEpochMs > 0 && c.updated >= c.StartedAtEpochMs {
		c.DurationMs = new(c.updated - c.StartedAtEpochMs)
	}
	data, truncated, err := agyRead(root, "logs/transcript.jsonl", 2<<20)
	if err != nil || truncated {
		return callID
	}
	var turns, calls int
	for line := range bytes.SplitSeq(data, []byte{'\n'}) {
		if ctx.Err() != nil {
			return callID
		}
		if !bytes.Contains(line, []byte("PLANNER_RESPONSE")) {
			continue
		}
		var step struct {
			Type      string
			ToolCalls []json.RawMessage `json:"tool_calls"`
		}
		if json.Unmarshal(line, &step) == nil && step.Type == "PLANNER_RESPONSE" {
			turns++
			calls += len(step.ToolCalls)
		}
	}
	c.TurnCount = &turns
	c.ToolCallCount = &calls
	return callID
}

// Native task completion messages provide the exact original ACP call ID.
// For children, a progress message alone is not a completion signal.
func (a *agyActivity) results(ctx context.Context, finished []agyChild, seen agyRuns) {
	wanted := map[string]*agyChild{}
	for i := range finished {
		wanted[finished[i].SubagentID] = &finished[i]
	}
	latest := map[string]time.Time{}
	agyMessages(ctx, a.root, a.src.NativeID, func(msg agyMessage) {
		tool := msg.SourceMetadata.Tool
		if state, ok := seen[msg.Sender]; ok && tool.ConversationID == a.src.NativeID && tool.ToolCall.Name == "run_command" {
			state.callID = tool.ToolCall.ID
			seen[msg.Sender] = state
		}
		if child := wanted[msg.Sender]; child != nil && msg.Timestamp.After(latest[msg.Sender]) {
			latest[msg.Sender] = msg.Timestamp
			child.output = protocol.PromptPreview(msg.Content, 32768)
		}
	})
}
