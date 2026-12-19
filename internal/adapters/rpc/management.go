package rpc

import (
	"context"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type managementRoute struct {
	path           string
	grant          string
	idle           bool
	workspaceWrite bool
	gitSyncActions []string
	run            catalogHandler
}

// The same table supplies negotiated grants and the handlers behind them.
// Only compiled operations can construct native requests.
var managementRoutes = map[string][]managementRoute{
	"dsh": {
		{path: capri.DSHSharePath, grant: capri.DSHShare},
		{path: capri.DSHShareManagePath, grant: capri.DSHShareManage, workspaceWrite: true,
			gitSyncActions: []string{"enable", "setRelay", "clearRelay", "test", "create", "reconnect", "permissions", "plugins", "add", "remove", "primary"}},
		{path: capri.DSHSpeechPath, grant: capri.DSHSpeech},
		{path: capri.DSHSpeechManagePath, grant: capri.DSHSpeechManage, idle: true},
		{path: capri.DSHDocumentsPath, grant: capri.DSHDocuments},
		{path: capri.DSHDocumentsManagePath, grant: capri.DSHDocumentsManage, idle: true, workspaceWrite: true},
		{path: capri.DSHBrowserPath, grant: capri.DSHBrowser},
		{path: capri.DSHBrowserManagePath, grant: capri.DSHBrowserManage, idle: true, workspaceWrite: true},
		{path: capri.DSHReviewPath, grant: capri.DSHReview},
		{path: capri.DSHReviewManagePath, grant: capri.DSHReviewManage, idle: true, workspaceWrite: true,
			gitSyncActions: []string{"comment", "submit", "state", "sync", "merge", "autoMerge"}},
		{path: capri.DSHSkillsInspectPath, grant: capri.DSHSkills},
		{path: capri.DSHAgentsInspectPath, grant: capri.DSHAgents},
		{path: capri.DSHPluginsInspectPath, grant: capri.DSHPlugins},
		{path: capri.DSHWorkflowsInspectPath, grant: capri.DSHWorkflows},
		{path: capri.DSHTerminalPath, grant: capri.DSHTerminal},
		{path: capri.DSHTerminalManagePath, grant: capri.DSHTerminalManage, workspaceWrite: true},
		{path: capri.DSHSchedulePath, grant: capri.DSHSchedule},
		{path: capri.DSHScheduleManagePath, grant: capri.DSHScheduleManage, workspaceWrite: true},
		{path: capri.DSHHostsPath, grant: capri.DSHHosts},
		{path: capri.DSHHostsManagePath, grant: capri.DSHHostsManage, idle: true, workspaceWrite: true},
		{path: capri.DSHWorkflowsManagePath, grant: capri.DSHWorkflowsManage, idle: true, workspaceWrite: true},
		{path: capri.DSHSidechatPath, grant: capri.DSHSidechat},
		{path: capri.DSHSidechatManagePath, grant: capri.DSHSidechatManage, workspaceWrite: true},
		{path: capri.DSHWorkspacePath, grant: capri.DSHWorkspace},
		{path: capri.DSHWorkspaceManagePath, grant: capri.DSHWorkspaceManage, idle: true, workspaceWrite: true},
		{path: capri.DSHSkillsManagePath, grant: capri.DSHSkillsManage, idle: true, workspaceWrite: true},
		{path: capri.DSHAgentsManagePath, grant: capri.DSHAgentsManage, idle: true, workspaceWrite: true},
		{path: capri.DSHPluginsManagePath, grant: capri.DSHPluginsManage, idle: true, workspaceWrite: true},
		{path: capri.DSHMcpManagePath, grant: capri.DSHMcpManage, idle: true},
		{path: capri.DSHMcpAuthPath, grant: capri.DSHMcpAuth, idle: true},
		{path: capri.DSHSettingsPath, grant: capri.DSHSettings},
		{path: capri.DSHSettingsManagePath, grant: capri.DSHSettingsManage, idle: true},
		{path: capri.DSHToolsPath, grant: capri.DSHTools},
		{path: capri.DSHToolsManagePath, grant: capri.DSHToolsManage, idle: true, workspaceWrite: true},
	},
	"codex": {
		{path: capri.CodexProcessesPath, grant: capri.CodexProcesses, run: (*peer).codexProcesses},
		{path: capri.CodexProcessesManagePath, grant: capri.CodexProcessesManage, workspaceWrite: true, run: (*peer).startCodexProcess},
		{path: capri.CodexProcessInputPath, grant: capri.CodexProcessesManage, workspaceWrite: true, run: (*peer).controlCodexProcess},
		{path: capri.CodexFilesPath, grant: capri.CodexFiles, run: (*peer).readCodexFiles},
		{path: capri.CodexFilesManagePath, grant: capri.CodexFilesManage, idle: true, workspaceWrite: true, run: (*peer).changeCodexFiles},
		{path: capri.CodexProcessWatchPath, grant: capri.CodexFiles, run: (*peer).watchCodexFiles},
		{path: capri.CodexMcpStreamPath, grant: capri.CodexMcpStream, run: (*peer).controlCodexMcpStream},
		{path: capri.CodexMcpEventsPath, grant: capri.CodexMcpStream, run: (*peer).codexMcpEvents},
		{path: capri.CodexRealtimePath, grant: capri.CodexRealtime, run: (*peer).readCodexRealtime},
		{path: capri.CodexRealtimeManagePath, grant: capri.CodexRealtimeManage, run: (*peer).changeCodexRealtime},
		{path: capri.CodexSamplePath, grant: capri.CodexTurnsManage, run: (*peer).codexSample},
		{path: capri.CodexMarketplacePath, grant: capri.CodexMarketplace, run: (*peer).codexMarketplace},
		{path: capri.CodexMarketplaceManagePath, grant: capri.CodexMarketplaceManage, idle: true, workspaceWrite: true, run: (*peer).manageCodexMarketplace},
		{path: capri.CodexPluginsManagePath, grant: capri.CodexPluginsManage, idle: true, workspaceWrite: true, run: (*peer).manageCodexPlugin},
		{path: capri.CodexSkillsRootsPath, grant: capri.CodexSkillsManage, idle: true, run: (*peer).codexSkillsRoots},
		{path: capri.CodexAppsPath, grant: capri.CodexApps, run: (*peer).codexApps},
		{path: capri.CodexProvidersPath, grant: capri.CodexProviders, run: (*peer).readCodexProviders},
		{path: capri.CodexProvidersManagePath, grant: capri.CodexProvidersManage, idle: true, run: (*peer).changeCodexProviders},
		{path: capri.CodexConfigPath, grant: capri.CodexConfig, run: (*peer).readCodexConfig},
		{path: capri.CodexConfigManagePath, grant: capri.CodexConfigManage, idle: true, run: (*peer).changeCodexConfig},
		{path: capri.CodexMigrationPath, grant: capri.CodexMigration, run: (*peer).readCodexMigration},
		{path: capri.CodexMigrationManagePath, grant: capri.CodexMigrationManage, idle: true, workspaceWrite: true, run: (*peer).changeCodexMigration},
		{path: capri.CodexDiagnosticsPath, grant: capri.CodexDiagnostics, run: (*peer).readCodexDiagnostics},
		{path: capri.CodexDiagnosticsManagePath, grant: capri.CodexDiagnosticsManage, idle: true, workspaceWrite: true, run: (*peer).changeCodexDiagnostics},
		{path: capri.CodexEnvironmentsPath, grant: capri.CodexEnvironments, run: (*peer).readCodexEnvironments},
		{path: capri.CodexEnvironmentsManagePath, grant: capri.CodexEnvironmentsManage, idle: true, workspaceWrite: true, run: (*peer).changeCodexEnvironments},
		{path: capri.CodexHooksManagePath, grant: capri.CodexHooksManage, idle: true, run: (*peer).manageCodexHook},
		{path: capri.CodexMcpManagePath, grant: capri.CodexMcpManage, idle: true, run: (*peer).manageCodexMcp},
		{path: capri.CodexMcpAuthPath, grant: capri.CodexMcpAuth, idle: true, run: (*peer).codexMcpLogin},
		{path: capri.CodexMemoryPath, grant: capri.CodexMemory, run: (*peer).readCodexMemory},
		{path: capri.CodexMemoryManagePath, grant: capri.CodexMemoryManage, idle: true, run: (*peer).changeCodexMemory},
		{path: capri.CodexProjectsPath, grant: capri.CodexProjects, run: (*peer).readCodexProjects},
		{path: capri.CodexProjectsManagePath, grant: capri.CodexProjectsManage, idle: true, run: (*peer).changeCodexProjects},
		{path: capri.CodexContextPath, grant: capri.CodexContext, run: (*peer).readCodexContext},
		{path: capri.CodexContextManagePath, grant: capri.CodexContextManage, idle: true, run: (*peer).changeCodexContext},
		{path: capri.CodexSubmissionsPath, grant: capri.CodexSubmissions, run: (*peer).codexSubmissions},
		{path: capri.CodexSubmissionsManagePath, grant: capri.CodexSubmissionsManage, run: (*peer).changeCodexSubmissions},
		{path: capri.CodexSubmissionStartPath, grant: capri.CodexSubmissionsManage, idle: true, run: (*peer).prepareCodexSubmission},
		{path: capri.CodexTurnsPath, grant: capri.CodexTurns, run: (*peer).readCodexTurns},
		{path: capri.CodexTurnsManagePath, grant: capri.CodexTurnsManage, run: (*peer).changeCodexTurn},
	},
}

func (driver *Driver) addManagement(actions []protocol.Extension) []protocol.Extension {
	for _, route := range managementRoutes[driver.Kind] {
		name, ok := strings.CutPrefix(route.path, capri.ExtensionPrefix+driver.Kind+"/")
		if driver.Kind == "dsh" {
			route.run = harnessOperation(name)
		}
		if !ok || route.run == nil {
			panic("invalid native route: " + route.path)
		}
		action := driver.catalogAction(name, route.grant, route.idle, route.run)
		action.WorkspaceWrite = route.workspaceWrite
		action.GitSyncActions = route.gitSyncActions
		actions = append(actions, action)
	}
	return actions
}

// A field allowlist also keeps the public target, the action selector, and any
// stale or forged thread IDs out of native calls.
func fields(input object, names ...string) object {
	out := make(object, len(names))
	for _, name := range names {
		if value, ok := input[name]; ok {
			out[name] = value
		}
	}
	return out
}

func actionName(input object) string { return stdio.Text(input["action"]) }

// The route is compiled into the capability table and the target is always
// the attached agent, regardless of fields supplied by the browser.
func harnessOperation(name string) catalogHandler {
	return func(p *peer, ctx context.Context, input object) (any, error) {
		delete(input, "sessionId")
		delete(input, "runtimeId")
		delete(input, "cwd")
		result, err := call(p.client, ctx, "_capri/manage", object{"sessionId": p.id, "route": name, "input": input})
		if err != nil {
			return nil, err
		}
		if result["sessionId"] != p.id || result["route"] != name || result["value"] == nil {
			return nil, protocol.ErrConflict
		}
		value := result["value"]
		switch name {
		case "review/read", "review/manage":
			// Forge resolves failed reads and writes with a code and message.
			// An unknown outcome can mean a write was already applied.
			reply := stdio.Map(value)
			switch reply["code"] {
			case "stale":
				return nil, &protocol.HTTPError{Code: 409, Msg: "提交已更新，请重新检查代码差异和最新的 SHA"}
			case "unknown":
				return nil, &protocol.HTTPError{Code: 409, Msg: "无法确认操作结果，请先在代码托管平台核实变更"}
			case "failed", "unsupported", "unavailable", "unauthenticated", "tool-missing", "rate-limited", "not-found", "too-large":
				return nil, &protocol.HTTPError{Code: 502, Msg: stdio.RedactText(stdio.Text(reply["message"]))}
			}
		case "schedule/read", "schedule/manage":
			// DSH returns lookup misses and rejected edits as resolved values.
			switch stdio.Map(value)["code"] {
			case "schedule_not_found":
				return nil, &protocol.HTTPError{Code: 404, Msg: "找不到该日程，请刷新日程列表"}
			case "delivery_cursor_not_found":
				return nil, &protocol.HTTPError{Code: 400, Msg: "找不到这条投递记录，请从第一页重新查询"}
			case "schedule_conflict":
				return nil, &protocol.HTTPError{Code: 409, Msg: "日程已被修改，请重新查看详情并核对更新时间"}
			case "schedule_execution_pending":
				return nil, &protocol.HTTPError{Code: 409, Msg: "该日程正在排队、执行或等待下一次可投递时间"}
			}
		case "settings/read", "settings/manage", "plugins/inspect", "plugins/manage", "agents/inspect", "agents/manage", "hosts/read", "hosts/manage":
			value = stdio.RedactConfig(value)
		}
		if name == "settings/manage" || name == "agents/manage" && actionName(input) != "select" {
			p.driver.previewMu.Lock()
			p.driver.previewAt = time.Time{}
			p.driver.previewMu.Unlock()
		}
		return value, nil
	}
}

func (p *peer) threadCall(ctx context.Context, method string, params object) (object, error) {
	params["threadId"] = p.id
	result, err := call(p.client, ctx, method, params)
	if err != nil {
		return nil, err
	}
	if id := stdio.Text(result["threadId"]); id != "" && id != p.id {
		return nil, protocol.ErrConflict
	}
	if id := stdio.Text(stdio.Map(result["thread"])["id"]); id != "" && id != p.id {
		return nil, protocol.ErrConflict
	}
	return result, nil
}
