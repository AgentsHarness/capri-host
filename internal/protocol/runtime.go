// Package protocol is the in-process Capri runtime SPI. It has no dependency
// on the HTTP server, a particular agent, or the Host's storage layout.
//
// Core contract: Driver{Info, Open}, Peer{Start, Cancel, Close, Done}, Sink.
// Optional domain groups:
//   - Models: ModelPreviewer, ModelDiscoverer, CompleteModelPreviewer, Models, ModelOptions
//   - Modes: ModePreviewer, CwdModePreviewer, CompleteModePreviewer, RestoredMode, ModeRestorer, SessionControls, ModeOverrides, ModeController, LivePermissionController, LiveModeController
//   - History/Replay: SessionArchive, ActiveArchive, SessionLibrary, NativeDeleter, NativeHistory, NativeMetadata, HistorySupplement, ReplayBuilder
//   - Branch/Compact: NativeRenamer, Compactor, Brancher, Rewinder, WorktreeResumer
//   - Queue: HostQueue, BatchQueue, QueueAdmission, QueueController, Interjector
//   - Activity: TaskRegistry, SubagentRegistry, TaskProber, TaskLogger, TaskKiller, SubagentCanceller, SubagentMessenger, TerminalBackgrounder, StoredActivity
//   - Extensions: SessionExtensions (prefer `catalog.*` for standard MCP/Plugins/Skills/Agents/Hooks/Workflows), ProviderExtensions, PromptExtensions, Goals
//   - Stats & Lifecycle: NativeStats, ArchiveStats, LiveStats, StatsRevisioner, ProcessPeer, KeepAlivePeer, ArchiveWriterPeer, HostTitlePolicy
package protocol

import (
	"context"
	"errors"
	"strings"
	"time"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

var (
	ErrNotFound     = errors.New("会话不存在")
	ErrUnsupported  = errors.New("当前运行时不支持此操作")
	ErrBusy         = errors.New("请先停止当前回合")
	ErrSessionInUse = errors.New("此对话正由另一个客户端使用")
	ErrNoRollout    = errors.New("原生线程尚无会话记录")
	ErrConflict     = errors.New("会话状态冲突")
	ErrInvalid      = errors.New("参数无效")
)

// SessionInUseCode is shared by synchronous RPC failures and live prompt errors.
const SessionInUseCode = "session_in_use"

// NativeID is empty for creation. A missing required file must fail recovery.
type OpenOptions struct {
	ID, Cwd, NativeID, File string
	RequireFile             bool
	Model, Effort           string
	SelectingModel          bool // An explicit model write follows Open, so a stale preference can be replaced.
	Fast                    *bool
	AgentPreset             string
	Permission              string
	Plan                    *bool
	// Optional session seeds for agents that support native session creation.
	AdditionalDirectories []string
	MCPServers            []map[string]any
	Meta                  map[string]any
}

// OpenResult contains the native identity and state actually negotiated.
type OpenResult struct {
	NativeID, File     string
	Model, Effort, API string
	Fast               *bool
	WindowSize         int64
}

type Prompt struct {
	// Only a driver may resume an entry from its native submission queue.
	NativeSubmissionID string `json:"-"`
	// QuestionTimeout applies only to host-managed questions. Zero disables the host deadline.
	QuestionTimeout *time.Duration
	ID              string
	Blocks          []capri.ContentBlock
	Behavior        string
	MessageID       string
	Meta            map[string]any
}

// Only the explicit composer shell block is executable. Plain text starting
// with !, pasted snippets and prompt attachments stay on the prompt path.
func (prompt Prompt) ShellCommand() (string, bool) {
	for _, block := range prompt.Blocks {
		meta, _ := block["_meta"].(map[string]any)
		cmd, marked := meta["bash_command"]
		text, _ := cmd.(string)
		if !marked {
			continue
		}
		if len(prompt.Blocks) != 1 || block["type"] != "text" || block["text"] != text || strings.TrimSpace(text) == "" {
			return "", true
		}
		return text, true
	}
	return "", false
}

// A driver may emit during Open. The sink belongs to this connection only.
type Driver interface {
	Info() capri.RuntimeInfo
	Open(context.Context, OpenOptions, Sink) (Peer, OpenResult, error)
}

// BackgroundDriver is optional. The manager calls RunBackground at most once
// per available driver, off the serving path. Stop all work on cancellation.
type BackgroundDriver interface {
	RunBackground(context.Context)
}

// IdlePolicy lets a driver with one process per session limit its warm peers.
type IdlePolicy interface {
	IdleLimits() (maxIdle int, timeout time.Duration)
}

// Start's context bounds acceptance. The turn continues until a terminal event,
// cancellation or disconnect. Close detaches this session from a shared process.
type Peer interface {
	Turns
	Close()
	Done() <-chan struct{}
}

// Turns is shared by a borrowed peer and the Host's managed turn controller.
type Turns interface {
	Start(context.Context, Prompt) error
	Cancel(context.Context) error
}

type CancelOptions interface {
	CancelWithMeta(context.Context, map[string]any) error
}

// ModelOptions preserves provider warnings and supports a selectable window.
type ModelOptions interface {
	SetModelOptions(context.Context, capri.SetModelRequest) (string, error)
}

// ModelPreviewer reads local metadata without starting an Agent. Models belongs to a live peer.
type ModelPreviewer interface {
	Preview(context.Context) (capri.ModelCatalog, error)
}
type Models interface {
	Models(context.Context) (capri.ModelCatalog, error)
	SetModel(context.Context, string, string) error
}

// WorkspaceRoots stays immutable across snapshots. HistorySource is also a map key.
type WorkspaceRoots struct {
	AdditionalDirectories []string `json:"additionalDirectories,omitempty"`
}

// Limit bounds a single read (e.g. the prefix before an in-flight turn).
// Zero means read the complete source.
type HistorySource struct {
	Roots                   *WorkspaceRoots
	ID, Cwd, NativeID, File string
	Limit                   int64
}

type DiscoveredSession struct {
	HistorySource
	Title            string
	Created, Updated int64
}

// NativeHistory owns the durable timeline. The host buffers only live events.
type NativeHistory interface {
	Discover() []DiscoveredSession
	History(context.Context, HistorySource) ([]map[string]any, error)
}

// NativeMetadata lets the host rebuild titles without storing prompt previews.
type NativeMetadata interface {
	Describe(HistorySource) (DiscoveredSession, error)
}

type InteractionKind string

const (
	Permission InteractionKind = "permission"
	Question   InteractionKind = "select"
	Questions  InteractionKind = "questions"
	Input      InteractionKind = "input"
	MCPElicit  InteractionKind = "mcp_elicit"
)

type Option struct{ ID, Label, Description string }

// QuestionItem retains the provider ID. The browser keys answers by the
// displayed question text, including for single-item questionnaires.
type QuestionItem struct {
	ID          string
	Title       string `json:"question"`
	Header      string
	Detail      string
	Options     []Option
	MultiSelect bool
}

type QuestionAnswer struct {
	ID       string   `json:"id"`
	Selected []string `json:"selected"`
	Custom   string   `json:"custom,omitempty"`
}

type Interaction struct {
	// NativeID, when present, is unique for this peer's lifetime.
	NativeID             string
	Kind                 InteractionKind
	Title                string
	Options              []Option
	Questions            []QuestionItem
	Elicitation          map[string]any
	AllowInput           bool
	Multiline            bool
	Prefill, Placeholder string
	Timeout              time.Duration
}

type Answer struct {
	OptionID, Value string
	Cancelled       bool
	Answers         []QuestionAnswer
	Content         map[string]any
}

// InteractionResponder binds a browser response to the pending request's
// session and creation time without adding methods to Driver or Peer.
type InteractionResponder interface {
	RespondInteraction(capri.ClientResponse) error
}

// Sink separates replayable data from live requests. The host claims an
// interaction once, including expiry. Reply is bound to the original peer.
type Sink struct {
	Emit func(Event)
	Ask  func(Interaction, func(Answer) error)
	// WithdrawInteraction closes a request already resolved by the native peer.
	WithdrawInteraction func(nativeID string)
}

// Metrics holds the current branch's metadata and the full session's consumption.
type Metrics struct {
	Stats                       capri.Stats
	Report                      *capri.UsageReport
	Model, Effort, API          string
	Messages, Compactions       *int64
	AutoCompactThresholdPercent *float64
	UsageCategories             []capri.ContextCategory
	CostByModel                 map[string]int64
	EstimatedByModel            map[string]bool
	MissingCost                 map[string]bool
	Incomplete                  bool
	ReasoningOmitted            bool
}

type NativeStats interface {
	Statistics(context.Context, HistorySource, int64, int64) (Metrics, error)
}

// ArchiveStats locates a native metrics log when the ACP replay itself
// omits usage. Returning a nil reader selects normal history aggregation.
type ArchiveStats interface {
	ArchiveStats(HistorySource) (string, NativeStats)
}

type LiveStats interface {
	RefreshStats(context.Context, *Metrics) error
}

// ModelDiscoverer fetches models lazily when local preview metadata is empty.
type ModelDiscoverer interface {
	DiscoverModels(context.Context) (capri.ModelCatalog, error)
}

// CompleteModelPreviewer signals that Preview returns the complete model catalog.
type CompleteModelPreviewer interface {
	CompleteModelPreview() bool
}

// StatsRevisioner reports a cache key component for native stats snapshots.
type StatsRevisioner interface {
	StatsRevision() string
}

// HostTitlePolicy opts a driver out of native rename APIs in favor of host titles.
type HostTitlePolicy interface {
	UseHostTitles() bool
}

// ProcessPeer exposes the OS process backing a live peer, when local.
type ProcessPeer interface {
	AgentPID() int
}

// KeepAlivePeer keeps an idle peer open while it owns live background resources.
type KeepAlivePeer interface {
	KeepAlive() bool
}

// ArchiveWriterPeer reports that a live peer observes its own background commits.
type ArchiveWriterPeer interface {
	HoldsArchiveWriter() bool
}
