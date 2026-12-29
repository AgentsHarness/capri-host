package protocol

import (
	"errors"
	"maps"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type Kind string

const Notice Kind = "notice"

const (
	RetryStatus       Kind = "retry_status"
	TaskBackgrounded  Kind = "task_backgrounded"
	TaskCompleted     Kind = "task_completed"
	SubagentSpawned   Kind = "subagent_spawned"
	SubagentProgress  Kind = "subagent_progress"
	SubagentFinished  Kind = "subagent_finished"
	Text              Kind = "chunk"
	Thought           Kind = "thought"
	StreamDelta       Kind = "stream_delta"
	ToolCall          Kind = "tool_call"
	ToolUpdate        Kind = "tool_call_update"
	Usage             Kind = "usage"
	Model             Kind = "model"
	Modes             Kind = "modes_update"
	MCPServerStatus   Kind = "mcp_server_status"
	MCPServersUpdated Kind = "mcp_servers_updated"
	CommandsUpdated   Kind = "commands_update"
	Dequeue           Kind = "dequeue"
	NativeInput       Kind = "native_input"
	Prediction        Kind = "prediction"
	SteerDrained      Kind = "steer_drained"
	SteerCancelled    Kind = "steer_cancelled"
	FollowUpDrained   Kind = "followup_drained"
	InboxUpdated      Kind = "inbox_changed"
	Failed            Kind = "error"
	Cancelled         Kind = "cancelled"
	Done              Kind = "done"
)

// TurnID, when known, is the Capri prompt ID, never the provider's RPC ID.
// Context is a point-in-time window. Usage is one billable call only.
type Event struct {
	Type           Kind
	Retrying       bool
	Task           *capri.ActivityTask
	MCP            *MCPStatus
	Subagent       *capri.ActivitySubagent
	SubagentStatus string // SubagentFinished: completed, cancelled or failed
	TurnID         string
	Text           string
	ErrorCode      string
	StreamStartMs  int64
	TimestampMs    int64
	Thought        ThoughtSpan
	Steered        []capri.ContentBlock
	BatchMember    bool // Additional user message delivered in the same model request.
	Submission     *Prompt
	Drained        int
	Tool           *Tool
	Context        *capri.ContextUsage
	Compaction     *Compaction
	Usage          *UsageDelta
	Model          string
	Modes          *capri.RuntimeModes
	Commands       []Command
	InboxItems     []InboxItem
	Effort         *string // Optional replacement when cycling the native model or thinking level.
	API            string

	PredictionTurnID string // Native source ID shared by Done and its asynchronous Prediction.
}

func FailedTurn(turnID string, err error) Event {
	event := Event{Type: Failed, TurnID: turnID, Text: err.Error()}
	if errors.Is(err, ErrSessionInUse) {
		event.Text = ErrSessionInUse.Error()
		event.ErrorCode = SessionInUseCode
	}
	return event
}

// Ownership is transient. Only the live error carries the code, so replaying
// an old failed turn cannot put a reopened session back into read-only mode.
func (e Event) LiveError() capri.Event {
	out := capri.Event{"type": "error", "message": e.Text, "source": "agent"}
	if e.TurnID != "" {
		out["promptId"] = e.TurnID
		out["meta"] = map[string]any{"promptId": e.TurnID}
	}
	if e.ErrorCode != "" {
		out["code"] = e.ErrorCode
	}
	return out
}

// ThoughtSpan identifies a single reasoning item within a generation stream.
// Only the provider's item lifecycle can supply these timestamps.
type ThoughtSpan struct {
	ID             string
	StartMs, EndMs int64
}

func (s ThoughtSpan) Attach(meta map[string]any) {
	if s.ID != "" {
		meta["thoughtId"] = s.ID
	}
	if s.StartMs > 0 {
		meta["thoughtStartMs"] = s.StartMs
	}
	if s.EndMs > 0 {
		meta["thoughtEndMs"] = s.EndMs
	}
}

type MCPStatus struct {
	Name, Status, Detail string
}

type InboxItem struct {
	ID         string `json:"id"`
	Type       string `json:"type"`
	Delivery   string `json:"delivery"`
	Text       string `json:"text"`
	ImageCount int    `json:"imageCount,omitempty"`
	PromptID   string `json:"promptId,omitempty"`
	CreatedAt  int64  `json:"createdAt,omitempty"`
}

// A delta cannot carry a cumulative model breakdown or another nested delta.
type UsageDelta struct {
	capri.Tokens
	APIDurationMs int64  `json:"apiDurationMs,omitempty"`
	GenDurationMs int64  `json:"genDurationMs,omitempty"`
	FirstTokenMs  int64  `json:"firstTokenMs,omitempty"`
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
