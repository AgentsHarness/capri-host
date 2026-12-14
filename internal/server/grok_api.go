package server

import (
	"context"

	"github.com/AgentsHarness/capri-host/internal/grokapi"
)

// GrokAPI is installed only by hosts offering the Grok extension routes.
type GrokAPI interface {
	lifecycleAPI
	sessionAPI
	permissionAPI
	modelAPI
	mcpAPI
	taskAPI
	statsAPI
	goalAPI
	miscAPI
	extAPI
}

type lifecycleAPI interface {
	RestartAgent(ctx context.Context) error
}

type sessionAPI interface {
	ForkSession(ctx context.Context, sessionID string, params map[string]any) (map[string]any, error)
	SessionPlan(sessionID, cwd string) (string, bool)
	SessionLoadHistory(ctx context.Context, beforeID string) (map[string]any, error)
	SessionRunningTasks(sessionID, cwd string) ([]grokapi.TaskEvent, error)
	DetachedRunningTasks(ctx context.Context, sessionID, cwd string) []grokapi.TaskEvent
	SubagentMessage(ctx context.Context, sessionID, agentAddress string, queue bool, content []any) (map[string]any, error)
	CompactConversation(ctx context.Context, sessionID, note string) (map[string]any, error)
	Recap(ctx context.Context, sessionID string, auto bool) (map[string]any, error)
	RewindPoints(ctx context.Context, sessionID string) (map[string]any, error)
	RewindExecute(ctx context.Context, sessionID string, targetIndex int, mode string) (map[string]any, error)
	SchedulerDelete(ctx context.Context, sessionID, taskID string) (map[string]any, error)
}

type permissionAPI interface {
	SetPermissionMode(ctx context.Context, mode string) (map[string]any, error)
	PermissionsReset(ctx context.Context, sessionID string) (map[string]any, error)
	RespondPermissionWithMeta(requestID, optionID string, cancelled bool, scope *grokapi.PermissionScope, followupMessage string) error
}

type modelAPI interface {
	SetConfigOption(ctx context.Context, sessionID, configID, value string) (any, error)
	SetMode(ctx context.Context, sessionID, modeID string) (map[string]any, error)
	TogglePlanMode(ctx context.Context, sessionID string) (map[string]any, error)
	SetDefaultModelConfig(modelID, effort string) error
	ListCustomModels() ([]map[string]any, error)
	UpsertCustomModel(id string, values map[string]any) error
	DeleteCustomModel(id string) (defaultCleared bool, err error)
	ListModelFilters() (grokapi.ModelFilters, error)
	SetModelFilters(filters grokapi.ModelFilters) error
	ReloadModels(ctx context.Context) error
}

type mcpAPI interface {
	MCPList(ctx context.Context) (map[string]any, error)
	MCPUpsert(ctx context.Context, server map[string]any) (map[string]any, error)
	MCPDelete(ctx context.Context, name string) (map[string]any, error)
	MCPToggle(ctx context.Context, name string, enabled bool) (map[string]any, error)
	MCPAuthTrigger(ctx context.Context, name string) (map[string]any, error)
}

type taskAPI interface {
	TaskList(ctx context.Context, sessionID ...string) (map[string]any, error)
	TaskKill(ctx context.Context, sessionID, taskID, source string) (map[string]any, error)
	TaskLog(sessionID, cwd, taskID string) (*grokapi.TaskLog, error)
	SubagentCancel(ctx context.Context, sessionID, subagentID string) (map[string]any, error)
	TerminalPtyInput(ctx context.Context, terminalID, data string) (map[string]any, error)
}

type statsAPI interface {
	Billing(ctx context.Context, sessionID string) (map[string]any, error)
}

type goalAPI interface {
	GoalSet(ctx context.Context, sessionID, objective string, tokenBudget int64) (map[string]any, error)
	GoalStatus(sessionID string) (map[string]any, error)
	GoalPause(sessionID string) (map[string]any, error)
	GoalResume(sessionID string) (map[string]any, error)
	GoalClear(sessionID string) (map[string]any, error)
}

type miscAPI interface {
	MemoryFlush(ctx context.Context, sessionID string) (map[string]any, error)
	MemoryRewrite(ctx context.Context, sessionID, rawText, contextSummary string) (map[string]any, error)
	MemoryList(ctx context.Context, sessionID string) (map[string]any, error)
	MemoryToggle(ctx context.Context, sessionID string, enabled bool) (map[string]any, error)
	MemoryDream(ctx context.Context, sessionID string) (map[string]any, error)
	MemoryForget(ctx context.Context, sessionID, path, expectedContentHash string) (map[string]any, error)
	SetUiSettings(patch map[string]any) error
	SetToolsetSettings(patch map[string]any) error
	DismissModelDefaultCampaigns(ctx context.Context) error
	ConfigTOMLPath() (string, error)
	SetConfigAgentName(name string) error
	SetSubagentToggle(name string, enabled bool) error
}

type extAPI interface {
	XaiCall(ctx context.Context, method string, params map[string]any) (any, error)
	XaiNotify(ctx context.Context, method string, params map[string]any) (map[string]any, error)
}
