package grok

import (
	"context"

	"github.com/AgentsHarness/capri-host/internal/acp"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// ProviderExtensions is the fixed set of Grok-only operations that do not map
// to generic /api/session/catalog/* routes.
func (d *Driver) ProviderExtensions() []protocol.ProviderAction {
	active := func(string) string { return d.ActiveSessionID() }
	workspace := func(cwd string) string {
		if cwd == "" {
			return ""
		}
		return d.ActiveSessionID()
	}
	return []protocol.ProviderAction{
		{Path: capri.GrokTerminalPath, Capability: capri.GrokTerminal, SessionRequired: true, Run: d.terminal(false)},
		{Path: capri.GrokTerminalManagePath, Capability: capri.GrokTerminalManage, SessionRequired: true, WorkspaceWrite: true, Run: d.attached(d.terminal(true))},
		{Path: capri.GrokSessionSearchPath, Capability: capri.GrokHistorySearch, Run: d.handleSessionSearch},
		{Path: capri.GrokBtwPath, Capability: capri.GrokBtw, SessionRequired: true, Run: d.handleBtw},
		{Path: capri.GrokFSReadFilePath, Capability: capri.GrokFs, Run: d.fsReadWithOptions("x.ai/fs/read_file")},
		{Path: capri.GrokModelsSetDefaultPath, Capability: capri.GrokModelsManage, Run: d.handleSetDefaultModel},
		{Path: capri.GrokModelsListPath, Capability: capri.GrokModels, Run: d.handleCustomModels},
		{Path: capri.GrokModelsUpsertPath, Capability: capri.GrokModelsManage, Run: d.handleCustomModelUpsert},
		{Path: capri.GrokModelsDeletePath, Capability: capri.GrokModelsManage, Run: d.handleCustomModelDelete},
		{Path: capri.GrokModelsFiltersPath, Capability: capri.GrokModels, Run: d.handleModelFilters},
		{Path: capri.GrokModelsSetFiltersPath, Capability: capri.GrokModelsManage, Run: d.handleSetModelFilters},
		{Path: capri.GrokPersonasPath, Capability: capri.GrokPersonas, Get: true, ActiveSession: workspace, Run: d.handlePersonasList},
		{Path: capri.GrokPersonasPath, Capability: capri.GrokPersonasManage, ActiveSession: active, Run: d.handlePersonasCreate},
		{Path: capri.GrokPersonasDeletePath, Capability: capri.GrokPersonasManage, ActiveSession: active, Run: d.handlePersonasDelete},
		{Path: capri.GrokRestartPath, Capability: capri.GrokRestart, Run: d.handleAgentRestart},
		{Path: capri.GrokPlanPath, Capability: capri.GrokPlan, SessionRequired: true, Run: d.handleSessionPlan},
		{Path: capri.GrokModeSetPath, Capability: capri.GrokMode, ActiveSession: active, Run: d.handleSetMode},
		{Path: capri.GrokSchedulerDeletePath, Capability: capri.GrokScheduler, SessionRequired: true, Run: d.handleSchedulerDelete},
		{Path: capri.GrokModeTogglePlanPath, Capability: capri.GrokMode, ActiveSession: active, Run: d.handleTogglePlanMode},
		{Path: capri.GrokModeResetPath, Capability: capri.GrokMode, ActiveSession: active, Run: d.handlePermissionsReset},
		{Path: capri.GrokSettingsPath, Capability: capri.GrokSettings, Get: true, ActiveSession: workspace, Run: d.handleSettings},
		{Path: capri.GrokSettingsPath, Capability: capri.GrokSettingsManage, Run: d.handleSettingsUpdate},
	}
}

func (d *Driver) xaiCall(ctx context.Context, method string, params map[string]any) (map[string]any, error) {
	result, err := d.XaiCall(ctx, method, params)
	if err != nil {
		return nil, &protocol.MethodError{Method: "_" + method, Err: err}
	}
	return map[string]any{"ok": true, "result": result}, nil
}

func badRequest(msg string) error { return &protocol.HTTPError{Code: 400, Msg: msg} }

func (d *Driver) attached(run protocol.ProviderHandler) protocol.ProviderHandler {
	return func(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
		release, err := d.ReserveSessionAction(ctx, req.SessionID, req.SessionCwd)
		if err != nil {
			return nil, err
		}
		defer release()
		return run(ctx, req)
	}
}

func (d *Driver) terminal(write bool) protocol.ProviderHandler {
	return func(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
		var cmd acp.TerminalCommand
		if req.Decode(&cmd) != nil || write == (cmd.Action == "list" || cmd.Action == "wait") {
			return nil, protocol.ErrInvalid
		}
		if !write {
			if cmd.Action == "list" && cmd.StreamID == "" {
				result, err := d.ListTerminals(req.SessionID, req.SessionCwd)
				if err != nil {
					return nil, err
				}
				return map[string]any{"ok": true, "result": result}, nil
			}
			unloaded, err := d.CheckUnloadedSession(req.SessionID, req.SessionCwd)
			if err != nil {
				return nil, err
			}
			if unloaded {
				return nil, protocol.ErrNotFound
			}
			release, err := d.ReserveSessionAction(ctx, req.SessionID, req.SessionCwd)
			if err != nil {
				return nil, err
			}
			defer release()
		}
		result, err := d.RunTerminal(ctx, req.SessionID, req.SessionCwd, cmd)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "result": result}, nil
	}
}

func (d *Driver) PromptExtensions() []string {
	return []string{capri.GrokLoop, capri.GrokMedia, capri.CatalogWorkflowsManage}
}

// sessionKey 生成会话 id 参数：客户端显式给的 id 优先；否则 "" 让 XaiCall
// 填活动会话（无会话时返回 404）。
// key 是该方法要求的 wire 键（"sessionId" 或 snake 的 "session_id"）。
func sessionKey(key, sid string) map[string]any {
	return map[string]any{key: sid}
}
