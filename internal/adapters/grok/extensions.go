package grok

import (
	"context"

	"github.com/AgentsHarness/capri-host/internal/acp"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// ProviderExtensions is the complete fixed set of Grok management operations.
// The runtime manager enforces the policy on each entry before calling Run.
func (d *Driver) ProviderExtensions() []protocol.ProviderAction {
	active := func(string) string { return d.ActiveSessionID() }
	// A workspace-scoped inventory must match the active native context.
	workspace := func(cwd string) string {
		if cwd == "" {
			return ""
		}
		return d.ActiveSessionID()
	}
	return []protocol.ProviderAction{
		{Path: capri.GrokCloudPath, Capability: capri.GrokCloud, SessionRequired: true, Run: d.attached(d.cloud(false))},
		{Path: capri.GrokCloudManagePath, Capability: capri.GrokCloudManage, SessionRequired: true, WorkspaceWrite: true, GitSyncActions: []string{"create", "update", "delete", "terminate"}, Run: d.attached(d.cloud(true))},
		{Path: capri.GrokDraftsPath, Capability: capri.GrokFeedback, SessionRequired: true, Run: d.attached(d.feedbackDrafts(false))},
		{Path: capri.GrokDraftsManagePath, Capability: capri.GrokFeedbackManage, SessionRequired: true, WorkspaceWrite: true, GitSyncActions: []string{"send", "trace", "dismiss"}, Run: d.attached(d.feedbackDrafts(true))},
		{Path: capri.GrokSubagentPath, Capability: capri.GrokSubagent, SessionRequired: true, Run: d.attached(d.subagentDetails)},
		{Path: capri.GrokChangesPath, Capability: capri.GrokChanges, SessionRequired: true, Run: d.changes(false)},
		{Path: capri.GrokChangesManagePath, Capability: capri.GrokChangesManage, SessionRequired: true, WorkspaceWrite: true, GitSyncActions: []string{"comment", "deleteComment"}, Run: d.attached(d.changes(true))},
		{Path: capri.GrokCodePath, Capability: capri.GrokCode, SessionRequired: true, Run: d.attached(d.code)},
		{Path: capri.GrokTerminalPath, Capability: capri.GrokTerminal, SessionRequired: true, Run: d.terminal(false)},
		{Path: capri.GrokTerminalManagePath, Capability: capri.GrokTerminalManage, SessionRequired: true, WorkspaceWrite: true, Run: d.attached(d.terminal(true))},
		{Path: capri.GrokPluginsInspectPath, Capability: capri.GrokPluginsInspect, SessionRequired: true, Run: d.plugins(false)},
		{Path: capri.GrokPluginsManagePath, Capability: capri.GrokPluginsManage, SessionRequired: true, WorkspaceWrite: true, GitSyncActions: []string{"publish", "marketInstall", "marketUpdate", "syncBundle"}, Run: d.plugins(true)},
		{Path: capri.GrokSystemInspectPath, Capability: capri.GrokSystem, SessionRequired: true, Run: d.system(false)},
		{Path: capri.GrokSystemManagePath, Capability: capri.GrokSystemManage, SessionRequired: true, WorkspaceWrite: true, GitSyncActions: []string{"clone", "startWorker"}, Run: d.system(true)},
		{Path: capri.GrokBatchPath, Capability: capri.GrokBatch, SessionRequired: true, WorkspaceWrite: true, Run: d.runBatch},
		{Path: capri.GrokSessionSearchPath, Capability: capri.GrokHistorySearch, Run: d.handleSessionSearch},
		{Path: capri.GrokSessionsListPath, Capability: capri.GrokSessions, Run: d.handleRosterList},
		{Path: capri.GrokPromptHistoryPath, Capability: capri.GrokSessions, Run: d.handlePromptHistory},
		{Path: capri.GrokBtwPath, Capability: capri.GrokBtw, SessionRequired: true, Run: d.handleBtw},
		{Path: capri.GrokWorkspacesListPath, Capability: capri.GrokSessions, Run: d.handleWorkspacesList},
		{Path: capri.GrokSessionSharePath, Capability: capri.GrokSessionsManage, SessionRequired: true, Run: d.handleSessionShare},
		{Path: capri.GrokFeedbackPath, Capability: capri.GrokFeedback, SessionRequired: true, Run: d.handleFeedback},
		{Path: capri.GrokSessionStatePath, Capability: capri.GrokSessions, SessionRequired: true, Run: d.handleSessionStateExt},
		{Path: capri.GrokSessionImportPath, Capability: capri.GrokSessionsManage, SessionRequired: true, Run: d.handleSessionImport},
		{Path: capri.GrokSessionRepairPath, Capability: capri.GrokSessionsManage, SessionRequired: true, Run: d.handleSessionRepair},
		{Path: capri.GrokSessionUpdateMCPServersPath, Capability: capri.GrokMcpManage, SessionRequired: true, Run: d.handleSessionUpdateMcpServers},
		{Path: capri.GrokSessionAddLocalWorkspacePath, Capability: capri.GrokSessionsManage, SessionRequired: true, Run: d.handleSessionAddLocalWorkspace},
		{Path: capri.GrokSessionResolveWorktreeResumePath, Capability: capri.GrokSessions, SessionRequired: true, Run: d.handleSessionResolveWorktreeResume},
		{Path: capri.GrokSessionRehydratePath, Capability: capri.GrokSessionsManage, SessionRequired: true, Run: d.handleSessionRehydrate},
		{Path: capri.GrokSessionSummariesSessionListPath, Capability: capri.GrokSessions, Run: d.handleSessionSummariesSessionList},
		{Path: capri.GrokGitCheckoutCommitPath, Capability: capri.GrokGitManage, WorkspaceWrite: true, Run: d.handleGitCheckoutCommit},
		{Path: capri.GrokGitCurrentCommitPath, Capability: capri.GrokGit, Run: d.handleGitCurrentCommit},
		{Path: capri.GrokPRStatusPath, Capability: capri.GrokGit, Run: d.handlePRStatus},
		{Path: capri.GrokGitCheckoutSessionHeadPath, Capability: capri.GrokGitManage, SessionRequired: true, WorkspaceWrite: true, Run: d.handleGitCheckoutSessionHead},
		{Path: capri.GrokGitWorktreeRemovePath, Capability: capri.GrokGitManage, WorkspaceWrite: true, Run: d.handleWorktreeRemove},
		{Path: capri.GrokGitWorktreeApplyPath, Capability: capri.GrokGitManage, SessionRequired: true, WorkspaceWrite: true, Run: d.handleWorktreeApply},
		{Path: capri.GrokGitWorktreeCreateFromWorktreePath, Capability: capri.GrokGitManage, WorkspaceWrite: true, Run: d.createFromWorktree("x.ai/git/worktree/create_from_worktree")},
		{Path: capri.GrokGitWorktreeCreateFromWorktreeSyncPath, Capability: capri.GrokGitManage, WorkspaceWrite: true, Run: d.createFromWorktree("x.ai/git/worktree/create_from_worktree_sync")},
		{Path: capri.GrokGitWorktreeListPath, Capability: capri.GrokGit, Run: d.handleWorktreeList},
		{Path: capri.GrokGitWorktreeShowPath, Capability: capri.GrokGit, Run: d.handleWorktreeShow},
		{Path: capri.GrokGitWorktreeDetachPath, Capability: capri.GrokGitManage, WorkspaceWrite: true, Run: d.handleWorktreeDetach},
		{Path: capri.GrokGitWorktreeSalvagePath, Capability: capri.GrokGitManage, WorkspaceWrite: true, Run: d.handleWorktreeSalvage},
		{Path: capri.GrokGitWorktreeCleanArtifactsPath, Capability: capri.GrokGitManage, WorkspaceWrite: true, Run: d.handleWorktreeCleanArtifacts},
		{Path: capri.GrokGitWorktreeGCPath, Capability: capri.GrokGitManage, WorkspaceWrite: true, Run: d.handleWorktreeGc},
		{Path: capri.GrokGitWorktreeDBStatsPath, Capability: capri.GrokGit, Run: d.xaiNoArgs("x.ai/git/worktree/db/stats")},
		{Path: capri.GrokGitWorktreeDBRebuildPath, Capability: capri.GrokGitManage, WorkspaceWrite: true, Run: d.xaiNoArgs("x.ai/git/worktree/db/rebuild")},
		{Path: capri.GrokGitWorktreeDBPathPath, Capability: capri.GrokGit, Run: d.xaiNoArgs("x.ai/git/worktree/db/path")},
		{Path: capri.GrokMCPReadResourcePath, Capability: capri.GrokMcp, ActiveSession: active, Run: d.handleMCPReadResource},
		{Path: capri.GrokMCPAuthStatusPath, Capability: capri.GrokMcp, ActiveSession: active, Run: d.handleMCPAuthStatus},
		{Path: capri.GrokMCPSetupPath, Capability: capri.GrokMcpManage, ActiveSession: active, Run: d.handleMCPSetup},
		{Path: capri.GrokMCPToggleToolPath, Capability: capri.GrokMcpManage, ActiveSession: active, Run: d.handleMCPToggleTool},
		{Path: capri.GrokMCPCallPath, Capability: capri.GrokMcpCall, ActiveSession: active, Run: d.handleMCPCall},
		{Path: capri.GrokSkillsListPath, Capability: capri.GrokSkills, Run: d.handleSkillsList},
		{Path: capri.GrokSkillsTogglePath, Capability: capri.GrokSkillsManage, Run: d.handleSkillsToggle},
		{Path: capri.GrokSkillsAddPath, Capability: capri.GrokSkillsManage, Run: d.handleSkillsAdd},
		{Path: capri.GrokSkillsRemovePath, Capability: capri.GrokSkillsManage, Run: d.handleSkillsRemove},
		{Path: capri.GrokSkillsRefreshBaselinePath, Capability: capri.GrokSkillsManage, Run: d.xaiNoArgs("x.ai/skills/refresh-baseline")},
		{Path: capri.GrokHooksListPath, Capability: capri.GrokHooks, ActiveSession: active, Run: d.handleHooksList},
		{Path: capri.GrokHooksActionPath, Capability: capri.GrokHooksManage, ActiveSession: active, Run: d.handleHooksAction},
		{Path: capri.GrokWorkflowsListPath, Capability: capri.GrokWorkflows, ActiveSession: active, Run: d.handleWorkflowsList},
		{Path: capri.GrokSkillsResetPath, Capability: capri.GrokSkillsManage, Run: d.handleSkillsReset},
		{Path: capri.GrokSkillsConfigPath, Capability: capri.GrokSkills, Run: d.handleSkillsConfig},
		{Path: capri.GrokFSListPath, Capability: capri.GrokFs, Run: d.fsReadWithOptions("x.ai/fs/list")},
		{Path: capri.GrokFSReadFilePath, Capability: capri.GrokFs, Run: d.fsReadWithOptions("x.ai/fs/read_file")},
		{Path: capri.GrokFSExistsPath, Capability: capri.GrokFs, Run: d.fsPathOnly("x.ai/fs/exists")},
		{Path: capri.GrokFSWriteFilePath, Capability: capri.GrokFsManage, WorkspaceWrite: true, Run: d.handleFSWriteFile},
		{Path: capri.GrokFSDeleteFilePath, Capability: capri.GrokFsManage, WorkspaceWrite: true, Run: d.fsPathOnly("x.ai/fs/delete_file")},
		{Path: capri.GrokModelsSetDefaultPath, Capability: capri.GrokModelsManage, Run: d.handleSetDefaultModel},
		{Path: capri.GrokModelsListPath, Capability: capri.GrokModels, Run: d.handleCustomModels},
		{Path: capri.GrokModelsUpsertPath, Capability: capri.GrokModelsManage, Run: d.handleCustomModelUpsert},
		{Path: capri.GrokModelsDeletePath, Capability: capri.GrokModelsManage, Run: d.handleCustomModelDelete},
		{Path: capri.GrokModelsFiltersPath, Capability: capri.GrokModels, Run: d.handleModelFilters},
		{Path: capri.GrokModelsSetFiltersPath, Capability: capri.GrokModelsManage, Run: d.handleSetModelFilters},
		{Path: capri.GrokAgentsPath, Capability: capri.GrokAgents, Get: true, ActiveSession: workspace, Run: d.handleAgentsList},
		{Path: capri.GrokAgentsDefaultPath, Capability: capri.GrokAgentsManage, Run: d.handleAgentsDefault},
		{Path: capri.GrokAgentsTogglePath, Capability: capri.GrokAgentsManage, Run: d.handleAgentsToggle},
		{Path: capri.GrokPersonasPath, Capability: capri.GrokPersonas, Get: true, ActiveSession: workspace, Run: d.handlePersonasList},
		{Path: capri.GrokPersonasPath, Capability: capri.GrokPersonasManage, ActiveSession: active, Run: d.handlePersonasCreate},
		{Path: capri.GrokPersonasDeletePath, Capability: capri.GrokPersonasManage, ActiveSession: active, Run: d.handlePersonasDelete},
		{Path: capri.GrokRestartPath, Capability: capri.GrokRestart, Run: d.handleAgentRestart},
		{Path: capri.GrokPlanPath, Capability: capri.GrokPlan, SessionRequired: true, Run: d.handleSessionPlan},
		{Path: capri.GrokModeSetPath, Capability: capri.GrokMode, ActiveSession: active, Run: d.handleSetMode},
		{Path: capri.GrokSchedulerDeletePath, Capability: capri.GrokScheduler, SessionRequired: true, Run: d.handleSchedulerDelete},
		{Path: capri.GrokModeTogglePlanPath, Capability: capri.GrokMode, ActiveSession: active, Run: d.handleTogglePlanMode},
		{Path: capri.GrokModeResetPath, Capability: capri.GrokMode, ActiveSession: active, Run: d.handlePermissionsReset},
		{Path: capri.GrokMCPListPath, Capability: capri.GrokMcp, Get: true, ActiveSession: workspace, Run: d.handleMCPList},
		{Path: capri.GrokMCPTogglePath, Capability: capri.GrokMcpManage, Run: d.handleMCPToggle},
		{Path: capri.GrokMCPAddPath, Capability: capri.GrokMcpManage, Run: d.handleMCPAdd},
		{Path: capri.GrokMCPRemovePath, Capability: capri.GrokMcpManage, Run: d.handleMCPRemove},
		{Path: capri.GrokMCPAuthTriggerPath, Capability: capri.GrokMcpAuth, Run: d.handleMCPAuthTrigger},
		{Path: capri.GrokPluginsPath, Capability: capri.GrokPlugins, Get: true, ActiveSession: workspace, ReadAlternatives: []string{capri.GrokSkills, capri.GrokHooks}, Run: d.handleExtensions},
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
	return []string{capri.GrokLoop, capri.GrokMedia, capri.GrokWorkflowsManage}
}

// 无参扩展方法由路由表指定，始终发送空对象。
func (d *Driver) xaiNoArgs(method string) protocol.ProviderHandler {
	return func(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
		return d.xaiCall(ctx, method, map[string]any{})
	}
}

// gitRootParams 把 git 端点的 {cwd?} 映射为 wire params（cwd 为空则不带 gitRoot）。
func gitRootParams(cwd string) map[string]any {
	params := map[string]any{}
	if cwd != "" {
		params["gitRoot"] = cwd
	}
	return params
}

// sessionKey 生成会话 id 参数：客户端显式给的 id 优先；否则 "" 让 XaiCall
// 填活动会话（无会话时返回 404）。
// key 是该方法要求的 wire 键（"sessionId" 或 snake 的 "session_id"）。
func sessionKey(key, sid string) map[string]any {
	return map[string]any{key: sid}
}
