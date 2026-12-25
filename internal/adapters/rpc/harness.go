package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (driver *Driver) harnessPeer(source protocol.HistorySource) (*peer, error) {
	if driver.Kind != "dsh" {
		return nil, protocol.ErrUnsupported
	}
	return driver.attachedPeer(source)
}

func (driver *Driver) attachedPeer(source protocol.HistorySource) (*peer, error) {
	driver.mu.RLock()
	defer driver.mu.RUnlock()
	connection := driver.peers[source.NativeID]
	if source.NativeID == "" || connection == nil || connection.id != source.NativeID || connection.publicID != source.ID || source.Cwd != connection.cwd {
		return nil, protocol.ErrNotFound
	}
	return connection, nil
}

func (driver *Driver) SessionExtensions() []protocol.Extension {
	changesExt := protocol.Extension{Name: "changes", Capability: capri.CatalogChanges, Timeout: 20 * time.Second, Run: driver.sessionChanges}
	if driver.Kind == "codex" {
		return append(driver.addManagement(driver.codexCatalogExtensions()), changesExt)
	}
	if driver.Kind == "agy" {
		return []protocol.Extension{
			{Name: "mcp/list", Capability: capri.CatalogMcp, Timeout: 15 * time.Second, Run: driver.agyMCPList},
			{Name: "mcp/manage", Capability: capri.CatalogMcpManage, Idle: true, Timeout: 25 * time.Second, Run: driver.agyMCPManage},
			{Name: "plugins/list", Capability: capri.CatalogPlugins, Timeout: 20 * time.Second, Run: driver.agyPluginsList},
			{Name: "plugins/manage", Capability: capri.CatalogPluginsManage, Idle: true, Timeout: 25 * time.Second, Run: driver.agyPluginsManage},
			{Name: "skills/list", Capability: capri.CatalogSkills, Timeout: 15 * time.Second, Run: driver.agySkillsList},
			{Name: "hooks/list", Capability: capri.CatalogHooks, Timeout: 15 * time.Second, Run: driver.agyHooksList},
			{Name: "hooks/manage", Capability: capri.CatalogHooksManage, WorkspaceWrite: true, Timeout: 15 * time.Second, Run: driver.agyHooksManage},
			{Name: "agents/list", Capability: capri.CatalogAgents, Timeout: 15 * time.Second, Run: driver.agyAgentsList},
			{Name: "settings/read", Capability: capri.CatalogSettings, RuntimeScoped: true, Timeout: 10 * time.Second, Run: driver.agySettingsRead},
			changesExt,
		}
	}
	if driver.Kind != "dsh" {
		return nil
	}
	return append(driver.addManagement([]protocol.Extension{
		driver.catalogAction("plugins/list", capri.DSHPlugins, false, harnessCatalog("plugins")),
		driver.catalogAction("workflows/list", capri.DSHWorkflows, false, harnessCatalog("workflows")),
		driver.catalogAction("agents/list", capri.DSHAgents, false, harnessCatalog("agents")),
		driver.catalogAction("mcp/list", capri.DSHMcp, false, harnessCatalog("mcp")),
		driver.catalogAction("mcp/read-resource", capri.DSHMcp, false, harnessCatalog("read")),
		driver.catalogAction("mcp/call", capri.DSHMcpCall, true, harnessCatalog("call")),
		{Name: "skills/list", Capability: capri.DSHSkills, Live: true, Run: driver.skills},
		{Name: "team", Capability: capri.DSHTeam, Live: true, Run: driver.team},
		{Name: "team/update", Capability: capri.DSHTeamManage, Live: true, Idle: true, Run: driver.updateTeam},
	}), changesExt)
}

func (driver *Driver) harnessRead(ctx context.Context, source protocol.HistorySource, method string, change *capri.DSHTeamChange) (object, error) {
	connection, err := driver.harnessPeer(source)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	params := object{"sessionId": connection.id}
	if change != nil {
		params["change"] = change
	}
	return call(connection.client, ctx, method, params)
}

func (driver *Driver) skills(ctx context.Context, source protocol.HistorySource, _ json.RawMessage) (any, error) {
	result, err := driver.harnessRead(ctx, source, "_capri/skills", nil)
	if err != nil {
		return nil, err
	}
	return result["items"], nil
}

func (driver *Driver) team(ctx context.Context, source protocol.HistorySource, _ json.RawMessage) (any, error) {
	return driver.teamState(ctx, source, nil)
}

func (driver *Driver) updateTeam(ctx context.Context, source protocol.HistorySource, raw json.RawMessage) (any, error) {
	var change capri.DSHTeamChange
	if json.Unmarshal(raw, &change) != nil {
		return nil, protocol.ErrInvalid
	}
	switch change.Action {
	case "enable", "disable":
	case "create", "edit":
		change.Subject = strings.TrimSpace(change.Subject)
		if change.Subject == "" || change.Action == "edit" && (change.TaskID == "" || change.ExpectedRevision < 1) {
			return nil, protocol.ErrInvalid
		}
	case "claim", "release", "complete", "reopen", "set_dependencies":
		if change.TaskID == "" || change.ExpectedRevision < 1 || change.Action == "set_dependencies" && change.BlockedBy == nil {
			return nil, protocol.ErrInvalid
		}
	default:
		return nil, protocol.ErrInvalid
	}
	return driver.teamState(ctx, source, &change)
}

func (driver *Driver) teamState(ctx context.Context, source protocol.HistorySource, change *capri.DSHTeamChange) (any, error) {
	result, err := driver.harnessRead(ctx, source, "_capri/team", change)
	if err != nil {
		return nil, err
	}
	var state capri.DSHTeamState
	if decodeResult(result, &state) != nil || state.Tasks == nil {
		return nil, protocol.ErrConflict
	}
	return state, nil
}

func (connection *peer) Commands(ctx context.Context) ([]protocol.Command, error) {
	if connection.driver.Kind == "agy" {
		return connection.readAGYCommands(ctx)
	}
	if connection.driver.Kind == "codex" {
		skills, err := connection.codexSkillCommands(ctx)
		if err != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		commands := []protocol.Command{
			{Name: "goal", Source: "runtime", Description: "查看或更改当前会话目标", ArgHint: "[目标 | status | pause | resume | clear]"},
			{Name: "review", Source: "runtime", Description: "审查当前工作区或指定的改动", ArgHint: "[--base 分支 | --commit 提交 | 审查要求]"},
		}
		return append(commands, skills...), nil
	}
	if connection.driver.Kind != "dsh" {
		return nil, protocol.ErrUnsupported
	}
	result, err := call(connection.client, ctx, "_capri/commands", object{"sessionId": connection.id})
	if err != nil {
		return nil, err
	}
	var data struct{ Items []protocol.Command }
	if err := decodeResult(result, &data); err != nil {
		return nil, err
	}
	return data.Items, nil
}

func (connection *peer) Compact(ctx context.Context, instructions string) (object, error) {
	if connection.driver.Kind == "codex" {
		return connection.compactCodex(ctx, instructions)
	}
	if connection.driver.Kind == "agy" {
		return connection.compactAGY(ctx, instructions)
	}
	if connection.driver.Kind != "dsh" {
		return nil, protocol.ErrUnsupported
	}
	if strings.TrimSpace(instructions) != "" {
		return nil, errors.New("DeepSeek Harness 的 /compact 不接受额外指令")
	}
	result, err := call(connection.client, ctx, "_capri/compact", object{"sessionId": connection.id})
	if err != nil && ctx.Err() != nil {
		_ = connection.Cancel(context.Background())
	}
	return result, err
}

func (connection *peer) harnessUsage(params object) {
	if delta := harnessUsageDelta(stdio.Map(params["usage"])); delta != nil {
		connection.sink.Emit(protocol.Event{Type: protocol.Usage, Usage: delta})
	}
}

func harnessUsageDelta(raw object) *protocol.UsageDelta {
	var usage struct{ InputTokens, OutputTokens, CacheReadTokens, CacheWriteTokens, ReasoningTokens, TotalTokens int64 }
	if decodeResult(raw, &usage) != nil {
		return nil
	}
	input := usage.InputTokens + usage.CacheReadTokens + usage.CacheWriteTokens
	if usage.TotalTokens <= 0 {
		usage.TotalTokens = input + usage.OutputTokens
	}
	if usage.TotalTokens <= 0 || input < 0 || usage.OutputTokens < 0 {
		return nil
	}
	return &protocol.UsageDelta{Tokens: capri.Tokens{
		ModelCalls: 1, InputTokens: input, OutputTokens: usage.OutputTokens, TotalTokens: usage.TotalTokens,
		CachedReadTokens: usage.CacheReadTokens, CacheCreationTokens: usage.CacheWriteTokens, ReasoningTokens: usage.ReasoningTokens,
	}}
}
