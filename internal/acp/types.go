package acp

import (
	"encoding/json"

	"github.com/AgentsHarness/capri-hub/wire/session"
)

// Event is pushed to browsers via SSE (and later Hub).
type Event = session.Event

// ContentBlock is an ACP prompt content block (subset we accept from HTTP).
type ContentBlock = session.ContentBlock
type RuntimeInfo = session.RuntimeInfo

// SessionConfig for session/new.
type SessionConfig = session.SessionConfig

// Status is a snapshot for GET /api/status and SSE hello.
type Status = session.Status

// SessionState is the host-side live state of one session in the roster.
// The dashboard classification (TUI: Working/Active · Awaiting input ·
// Idle) is derived from Busy + AwaitingInput, which the host tracks from
// in-flight turns and pending client requests.
type SessionState struct {
	RuntimeID     string `json:"runtimeId,omitempty"`
	SessionID     string `json:"sessionId"`
	Cwd           string `json:"cwd,omitempty"`
	Title         string `json:"title,omitempty"`
	promptPreview string
	UpdatedAt     string `json:"updatedAt,omitempty"`
	// Busy includes in-flight prompts, observed turns, compaction and pending
	// interactions. Maintained by Bridge.syncBusyLocked.
	Busy bool `json:"busy"`
	// AwaitingInput: a permission / x.ai question is pending for this session.
	AwaitingInput   bool          `json:"awaitingInput"`
	LastActiveAt    int64         `json:"lastActiveAt,omitempty"`
	CreatedAt       int64         `json:"createdAt,omitempty"`
	Context         *ContextUsage `json:"context,omitempty"`
	ReasoningEffort string        `json:"reasoningEffort,omitempty"`

	// Runtime session model state (from session/new | session/load), used
	// for the ready event caption; not serialized.
	modes      any
	configOpts any
	models     any
	// Last permission known for this resident actor, from its attach seed or
	// a later client-wide toggle. Empty when the agent chose its own default.
	permissionMode string
	// Preserved only for an actor evicted by a whole-process idle stop.
	restorePermission string

	// sessionMeta: the `_meta` from the latest session/new | session/load |
	// session/resume response, exposed only through Status.SessionMeta.
	sessionMeta any

	// Latest context usage (session/update _meta.totalTokens / usage_update)
	// and git head (x.ai/git_head_changed) — served via /api/session-info;
	// not serialized.
	usageUsed   int64
	usageSize   int64
	gitBranch   string
	gitWorktree bool
	gitMainRepo string

	// backgroundTasks: latest snapshot from SessionUpdate::BackgroundTasks;
	// authoritative replacement for on-disk file scanning / lsof probe.
	backgroundTasks []taskProbe
	// Incremental task events can precede a full snapshot or its disk flush.
	liveTasks map[string]bool
	// Grok addresses are ephemeral capabilities, scoped to a single parent
	// attachment and child attempt. Never persist them in the roster.
	messageTargets map[string]subagentTarget
	// Only terminals created by this attachment belong to the session. The
	// native PTY registry and its notifications are process-wide.
	terminals        map[string]*managedTerminal
	openingTerminals int
	extensionUsers   int

	// busyCount: session/prompt turns currently in flight for this session.
	// Concurrent prompts are forwarded — the agent (xai-grok-shell) queues
	// mid-turn turns in its own pending_inputs — so several turns can be in
	// flight at once; only the last resolver may end the host's claim on
	// the session. Not serialized.
	busyCount       int
	activePromptID  string // First in-flight prompt until a native queue snapshot takes over.
	turnPrompts     map[string]string
	turnPromptOrder []string
	turnPromptRPC   map[string]bool
	lastPromptText  string
	lastPromptKey   string
	chunkPromptOpen bool
	lastTurnAt      int64
	lastTurnFailed bool
	lastPromptID   string
	lastAction     string
	switchingModel bool
	historyWrite   bool
	loading        int
	modelRevision  uint64
	compact        *manualCompact
	compactEnded   bool
	closing        bool

	// unloaded: grok no longer holds this session resident (idle-unload
	// called session/close). The row stays in the host roster so FE
	// session/list still shows it as idle and a later load/prompt can
	// session/load it back. Zero value (false) = still resident. Not
	// serialized.
	unloaded  bool
	restoring chan struct{}
	done      chan struct{} // lazily allocated for the lifetime of this roster entry
}

// observedTurn is one Bridge.turns entry: whether the agent is working on a
// turn for a session as inferred from its own event stream, and the unix-ms
// stamp of the update that last proved it.
type observedTurn struct {
	open   bool
	seenAt int64
}

// Only the public roster fields cross the host boundary. All process state
// (including live model maps and native task snapshots) stays under b.mu.
func (s SessionState) public() session.SessionState {
	models, _ := s.models.(map[string]any)
	modelID := modelText(models, "currentModelId", "current_model_id", "current")
	effort := modelText(models, "reasoningEffort", "reasoning_effort")
	if effort == "" {
		effort = s.ReasoningEffort
	}
	if s.usageSize > 0 || s.usageUsed > 0 {
		s.Context = &ContextUsage{Size: s.usageSize}
		if s.usageUsed > 0 {
			used := s.usageUsed
			s.Context.Used = &used
		}
	}
	if s.Title == "" {
		s.Title = s.promptPreview
	}
	return session.SessionState{SessionID: s.SessionID, RuntimeID: s.RuntimeID, Cwd: s.Cwd,
		LastTurnAt: s.lastTurnAt, LastTurnFailed: s.lastTurnFailed, LastPromptID: s.lastPromptID, LastAction: s.lastAction,
		Title: s.Title, UpdatedAt: s.UpdatedAt, Busy: s.Busy, Compacting: s.compact != nil, AwaitingInput: s.AwaitingInput,
		LastActiveAt: s.LastActiveAt, CreatedAt: s.CreatedAt, Context: s.Context, CurrentModelID: modelID, ReasoningEffort: effort}
}

func (s SessionState) State() string                { return s.public().State() }
func (s SessionState) MarshalJSON() ([]byte, error) { return json.Marshal(s.public().Snapshot()) }

// ClientCaps — intentionally no fs/terminal execution surface.
type ClientCaps = session.ClientCaps

type FSCaps = session.FSCaps

// DefaultClientCaps: pure agent execution — Client does not run fs/terminal.
func DefaultClientCaps() ClientCaps {
	return ClientCaps{
		FS:       FSCaps{ReadTextFile: false, WriteTextFile: false},
		Terminal: false,
	}
}

type PendingReq = session.PendingReq

// SessionInfoDetail — POST /api/session-info response: authoritative live
// details of the active session (TUI /session-info analog). The host serves
// this on demand so clients don't have to reconstruct state from cached
// events.
type SessionInfoDetail = session.Info
type ModelInfo = session.ModelInfo
