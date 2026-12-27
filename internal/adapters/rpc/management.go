package rpc

import (
	"context"
	"strings"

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
		{path: capri.DSHDocumentsPath, grant: capri.DSHDocuments},
		{path: capri.DSHTerminalPath, grant: capri.DSHTerminal},
		{path: capri.DSHTerminalManagePath, grant: capri.DSHTerminalManage, workspaceWrite: true},
		{path: capri.DSHSchedulePath, grant: capri.DSHSchedule},
		{path: capri.DSHScheduleManagePath, grant: capri.DSHScheduleManage, workspaceWrite: true},
		{path: capri.DSHSidechatPath, grant: capri.DSHSidechat},
		{path: capri.DSHSidechatManagePath, grant: capri.DSHSidechatManage, workspaceWrite: true},
	},
	"codex": {
		{path: capri.CodexProcessesPath, grant: capri.CodexProcesses, run: (*peer).codexProcesses},
		{path: capri.CodexProcessInputPath, grant: capri.CodexProcessesManage, workspaceWrite: true, run: (*peer).controlCodexProcess},
		{path: capri.CodexFilesPath, grant: capri.CodexFiles, run: (*peer).readCodexFiles},
		{path: capri.CodexProcessWatchPath, grant: capri.CodexFiles, run: (*peer).watchCodexFiles},
		{path: capri.CodexRealtimePath, grant: capri.CodexRealtime, run: (*peer).readCodexRealtime},
		{path: capri.CodexRealtimeManagePath, grant: capri.CodexRealtimeManage, run: (*peer).changeCodexRealtime},
		{path: capri.CodexSamplePath, grant: capri.CodexTurnsManage, run: (*peer).codexSample},
		{path: capri.CodexMemoryPath, grant: capri.CodexMemory, run: (*peer).readCodexMemory},
		{path: capri.CodexMemoryManagePath, grant: capri.CodexMemoryManage, idle: true, run: (*peer).changeCodexMemory},
		{path: capri.CodexContextPath, grant: capri.CodexContext, run: (*peer).readCodexContext},
		{path: capri.CodexSubmissionsPath, grant: capri.CodexSubmissions, run: (*peer).codexSubmissions},
		{path: capri.CodexSubmissionsManagePath, grant: capri.CodexSubmissionsManage, run: (*peer).changeCodexSubmissions},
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
