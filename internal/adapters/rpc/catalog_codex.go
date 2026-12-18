package rpc

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func (p *peer) codexPlugins(ctx context.Context, _ object) (any, error) {
	result, err := call(p.client, ctx, "plugin/installed", object{"cwds": []string{p.cwd}})
	if err != nil {
		return nil, err
	}
	markets, ok := result["marketplaces"].([]any)
	if !ok {
		return nil, protocol.ErrConflict
	}
	rows := []object{}
	for _, raw := range markets {
		market := stdio.Map(raw)
		for _, value := range stdio.List(market["plugins"]) {
			item := stdio.Map(value)
			if item["installed"] != true {
				continue
			}
			rows = append(rows, object{
				"name": item["name"], "source": market["name"], "enabled": item["enabled"],
				"description": stdio.Map(item["interface"])["shortDescription"], "version": item["localVersion"],
				"status": item["disabledReason"],
			})
		}
	}
	if len(rows) == 0 && len(stdio.List(result["marketplaceLoadErrors"])) > 0 {
		return nil, errors.New("Codex 无法加载插件市场")
	}
	return rows, nil
}

func (p *peer) codexHooks(ctx context.Context, _ object) (any, error) {
	result, err := call(p.client, ctx, "hooks/list", object{"threadId": p.id})
	if err != nil {
		return nil, err
	}
	entries, ok := result["data"].([]any)
	if !ok {
		return nil, protocol.ErrConflict
	}
	hooks, warnings := []object{}, []string{}
	for _, raw := range entries {
		entry := stdio.Map(raw)
		for _, value := range stdio.List(entry["hooks"]) {
			item := stdio.Map(value)
			name := codexHookName(item)
			row := object{
				"name": name, "event": item["eventName"], "handlerType": item["handlerType"],
				"matcher": item["matcher"], "pinned": item["isManaged"], "disabled": item["enabled"] == false,
				"trustStatus": item["trustStatus"], "source": item["source"], "pluginId": item["pluginId"],
			}
			if item["handlerType"] == "mcpTool" {
				row["command"] = stdio.Text(item["server"]) + " · " + stdio.Text(item["tool"])
			}
			if item["handlerType"] == "command" {
				row["command"] = item["command"]
			}
			if seconds, ok := item["timeoutSec"].(float64); ok {
				row["timeoutMs"] = seconds * 1000
			}
			hooks = append(hooks, row)
		}
		for _, warning := range stdio.List(entry["warnings"]) {
			warnings = append(warnings, stdio.Text(warning))
		}
		for _, issue := range stdio.List(entry["errors"]) {
			warnings = append(warnings, stdio.Text(stdio.Map(issue)["message"]))
		}
	}
	return object{"hooks": hooks, "loadErrors": warnings}, nil
}

// Native registrations may share a name across environments. Preserve the exact
// registration identity and resolve it again for a subsequent call or read.
type codexServer struct {
	raw  object
	name string
}

func (p *peer) codexServers(ctx context.Context) ([]codexServer, error) {
	params := object{"threadId": p.id}
	seen, names := map[string]bool{}, map[string]bool{}
	var servers []codexServer
	for {
		result, err := call(p.client, ctx, "mcpServerStatus/list", params)
		if err != nil {
			return nil, err
		}
		items, ok := result["data"].([]any)
		if !ok {
			return nil, protocol.ErrConflict
		}
		for _, raw := range items {
			item := stdio.Map(raw)
			name := stdio.Text(item["name"])
			if name == "" {
				return nil, protocol.ErrConflict
			}
			if env := stdio.Text(item["environmentId"]); env != "" {
				name += " · " + env
			}
			if names[name] {
				return nil, protocol.ErrConflict
			}
			names[name] = true
			servers = append(servers, codexServer{raw: item, name: name})
		}
		cursor := stdio.Text(result["nextCursor"])
		if cursor == "" {
			return servers, nil
		}
		if seen[cursor] {
			return nil, errors.New("MCP 服务游标重复")
		}
		seen[cursor] = true
		params["cursor"] = cursor
	}
}

func publicResources(values any) []object {
	items := []object{}
	for _, raw := range stdio.List(values) {
		resource := stdio.Map(raw)
		items = append(items, object{"name": resource["name"], "uri": resource["uri"], "uriTemplate": resource["uriTemplate"], "description": resource["description"]})
	}
	return items
}

func (p *peer) codexMcpList(ctx context.Context, _ object) (any, error) {
	servers, err := p.codexServers(ctx)
	if err != nil {
		return nil, err
	}
	rows := make([]object, 0, len(servers))
	var configured object
	if len(servers) > 0 {
		if snapshot, _, err := p.configSnapshot(ctx); err == nil {
			configured = stdio.Map(stdio.Map(snapshot["config"])["mcp_servers"])
		}
	}
	for _, server := range servers {
		item := server.raw
		tools := []object{}
		for _, value := range stdio.Map(item["tools"]) {
			tool := stdio.Map(value)
			if stdio.Text(tool["name"]) == "" {
				continue
			}
			tools = append(tools, object{"name": tool["name"], "description": tool["description"], "inputSchema": tool["inputSchema"]})
		}
		tools = appendDisabledTools(tools, stdio.Map(configured[server.name]))
		slices.SortFunc(tools, func(a, b object) int { return strings.Compare(stdio.Text(a["name"]), stdio.Text(b["name"])) })
		rows = append(rows, object{
			"name": server.name, "source": item["pluginId"], "status": item["runtimeStatus"], "authStatus": item["authStatus"],
			"url": item["httpOrigin"], "tools": tools, "toolsError": stdio.RedactText(stdio.Text(item["toolsError"])),
			"resources": publicResources(item["resources"]), "resourceTemplates": publicResources(item["resourceTemplates"]),
		})
	}
	return rows, nil
}

func (p *peer) mcpParams(ctx context.Context, body object, tool string) (object, error) {
	name := strings.TrimSpace(stdio.Text(body["server"]))
	if name == "" {
		return nil, protocol.ErrInvalid
	}
	servers, err := p.codexServers(ctx)
	if err != nil {
		return nil, err
	}
	for _, server := range servers {
		if server.name != name {
			continue
		}
		item := server.raw
		if tool != "" {
			found := false
			for _, raw := range stdio.Map(item["tools"]) {
				if stdio.Map(raw)["name"] == tool {
					found = true
					break
				}
			}
			if !found {
				return nil, errors.New("当前会话没有这个 MCP 工具")
			}
		}
		params := object{"server": item["name"], "threadId": p.id}
		if env := stdio.Text(item["environmentId"]); env != "" {
			params["environmentId"] = env
		}
		return params, nil
	}
	return nil, errors.New("当前会话没有这个 MCP 服务")
}

func (p *peer) codexMcpRead(ctx context.Context, body object) (any, error) {
	uri := strings.TrimSpace(stdio.Text(body["uri"]))
	if uri == "" {
		return nil, protocol.ErrInvalid
	}
	params, err := p.mcpParams(ctx, body, "")
	if err != nil {
		return nil, err
	}
	params["uri"] = uri
	return call(p.client, ctx, "mcpServer/resource/read", params)
}

func (p *peer) codexMcpCall(ctx context.Context, body object) (any, error) {
	tool := strings.TrimSpace(stdio.Text(body["tool"]))
	if tool == "" {
		return nil, protocol.ErrInvalid
	}
	args := object{}
	if value, present := body["args"]; present {
		var ok bool
		if args, ok = value.(object); !ok {
			return nil, protocol.ErrInvalid
		}
	}
	params, err := p.mcpParams(ctx, body, tool)
	if err != nil {
		return nil, err
	}
	params["tool"], params["arguments"] = tool, args
	return call(p.client, ctx, "mcpServer/tool/call", params)
}
