package protocol

import (
	"maps"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type Kind string

const Notice Kind = "notice"

const (
	TaskBackgrounded Kind = "task_backgrounded"
	TaskCompleted    Kind = "task_completed"
	SubagentSpawned  Kind = "subagent_spawned"
	SubagentFinished Kind = "subagent_finished"
	Text             Kind = "chunk"
	Thought          Kind = "thought"
	ToolCall         Kind = "tool_call"
	ToolUpdate       Kind = "tool_call_update"
	Usage            Kind = "usage"
	Model            Kind = "model"
	Dequeue          Kind = "dequeue"
	SteerDrained     Kind = "steer_drained"
	Failed           Kind = "error"
	Cancelled        Kind = "cancelled"
	Done             Kind = "done"
)

// TurnID, when known, is the Capri prompt ID, never the provider's RPC ID.
// Context is a point-in-time window. Usage is one billable call only.
type Event struct {
	Type           Kind
	Task           *capri.ActivityTask
	Subagent       *capri.ActivitySubagent
	SubagentStatus string // SubagentFinished: completed, cancelled or failed
	TurnID         string
	Text           string
	Steered        []capri.ContentBlock
	Drained        int
	Tool           *Tool
	Context        *capri.ContextUsage
	Compaction     *Compaction
	Usage          *UsageDelta
	Model          string
	API            string
}

// A delta cannot carry a cumulative model breakdown or another nested delta.
type UsageDelta struct {
	capri.Tokens
	APIDurationMs int64  `json:"apiDurationMs,omitempty"`
	CostUSDTicks  *int64 `json:"costUsdTicks,omitempty"`
	CostEstimated bool   `json:"costEstimated,omitempty"`
}

type Tool struct {
	ID, Kind, Title, Status      string
	RawInput, RawOutput, Content any
	// Preserve provider detail such as locations and structured diffs.
	Extra map[string]any
}

// Update builds a fresh envelope so live delivery and history share the
// same fields without writing into a provider's event map.
func (t Tool) Update(kind Kind) map[string]any {
	row := make(map[string]any, len(t.Extra)+8)
	maps.Copy(row, t.Extra)
	row["sessionUpdate"] = string(kind)
	row["toolCallId"] = t.ID
	if t.Kind != "" {
		row["kind"] = t.Kind
	}
	if t.Title != "" {
		row["title"] = t.Title
	}
	if t.Status != "" {
		row["status"] = t.Status
	}
	if t.RawInput != nil {
		row["rawInput"] = t.RawInput
	}
	if t.RawOutput != nil {
		row["rawOutput"] = t.RawOutput
	}
	if t.Content != nil {
		row["content"] = t.Content
	}
	return row
}
