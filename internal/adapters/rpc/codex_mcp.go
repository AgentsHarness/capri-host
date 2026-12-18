package rpc

import (
	"context"
	"errors"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

type codexLogin struct {
	name  string
	until time.Time
}

func (p *peer) waitingForLogin() bool {
	active := false
	p.logins.Range(func(key, value any) bool {
		if time.Now().Before(value.(codexLogin).until) {
			active = true
		} else {
			p.logins.CompareAndDelete(key, value)
		}
		return true
	})
	return active
}

// Some app-servers send loginId without threadId. Do not broadcast a
// completion to other sessions that happen to use the same server name.
func (driver *Driver) codexLoginOwner(client *stdio.Client, params object) string {
	loginID := stdio.Text(params["loginId"])
	if loginID == "" {
		return ""
	}
	driver.mu.RLock()
	defer driver.mu.RUnlock()
	for id, p := range driver.peers {
		if p.client != client {
			continue
		}
		if value, ok := p.logins.Load(loginID); ok {
			attempt := value.(codexLogin)
			if attempt.name == params["name"] && time.Now().Before(attempt.until) {
				return id
			}
		}
	}
	return ""
}

func (p *peer) codexLoginCompleted(params object) {
	p.logins.Delete(stdio.Text(params["loginId"]))
	if p.sink.Emit == nil {
		return
	}
	text := "MCP · " + stdio.Text(params["name"])
	if params["success"] == true {
		text += " 授权成功"
	} else {
		text += " 授权失败"
		if detail := stdio.RedactText(stdio.Text(params["error"])); detail != "" {
			text += " · " + detail
		}
	}
	p.sink.Emit(protocol.Event{Type: protocol.MCPServersUpdated})
	p.sink.Emit(protocol.Event{Type: protocol.Notice, Text: text})
}

func (p *peer) codexMcpStatus(params object) {
	name := stdio.Text(params["name"])
	if name == "" || p.sink.Emit == nil {
		return
	}
	if env := stdio.Text(params["environmentId"]); env != "" {
		name += " · " + env
	}
	p.sink.Emit(protocol.Event{Type: protocol.MCPServerStatus, MCP: &protocol.MCPStatus{
		Name: name, Status: stdio.Text(params["status"]), Detail: stdio.RedactText(stdio.Text(params["error"])),
	}})
}

func (p *peer) codexMcpLogin(ctx context.Context, input object) (any, error) {
	params, err := p.mcpParams(ctx, object{"server": input["name"]}, "")
	if err != nil {
		return nil, err
	}
	params["name"] = params["server"]
	delete(params, "server")
	for key, value := range fields(input, "scopes", "timeoutSecs", "clientRegistration") {
		params[key] = value
	}
	response, err := call(p.client, ctx, "mcpServer/oauth/login", params)
	if err != nil {
		return nil, err
	}
	if id := stdio.Text(response["loginId"]); id != "" {
		ttl := number(params["timeoutSecs"])
		if ttl <= 0 {
			ttl = 600
		}
		until := time.Now().Add(time.Duration(min(ttl, 3600)) * time.Second)
		p.logins.Store(id, codexLogin{name: stdio.Text(params["name"]), until: until})
	}
	return object{"url": response["authorizationUrl"], "loginId": response["loginId"]}, nil
}

func codexServerConfig(input object) (object, error) {
	command := strings.TrimSpace(stdio.Text(input["command"]))
	address := strings.TrimSpace(stdio.Text(input["url"]))
	if (command == "") == (address == "") {
		return nil, protocol.ErrInvalid
	}
	if command != "" {
		return fields(input, "command", "args", "env"), nil
	}
	parsed, err := url.Parse(address)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.User != nil {
		return nil, protocol.ErrInvalid
	}
	if input["type"] == "sse" {
		return nil, errors.New("Codex 的远程 MCP 需要 Streamable HTTP 地址")
	}
	config := object{"url": address}
	if headers := stdio.Map(input["headers"]); len(headers) > 0 {
		config["http_headers"] = headers
	}
	if key := stdio.Text(input["bearerTokenEnvVar"]); key != "" {
		config["bearer_token_env_var"] = key
	}
	return config, nil
}

func (p *peer) manageCodexMcp(ctx context.Context, input object) (any, error) {
	if input["action"] == "reload" {
		return call(p.client, ctx, "config/mcpServer/reload", object{})
	}
	name := strings.TrimSpace(stdio.Text(input["name"]))
	if name == "" || strings.ContainsAny(name, " /\\") {
		return nil, protocol.ErrInvalid
	}
	snapshot, version, err := p.configSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	servers := stdio.Map(stdio.Map(snapshot["config"])["mcp_servers"])
	existing := stdio.Map(servers[name])
	key := "mcp_servers." + tomlKey(name)
	var edit object
	if input["action"] == "add" {
		if existing != nil {
			return nil, errors.New("已存在同名 MCP 服务")
		}
		config, err := codexServerConfig(input)
		if err != nil {
			return nil, err
		}
		edit = configEdit(key, config)
	} else {
		if existing == nil {
			return nil, errors.New("当前配置中没有可编辑的同名服务")
		}
		enabled, ok := input["enabled"].(bool)
		switch actionName(input) {
		case "remove":
			edit = configEdit(key, nil)
		case "toggle":
			if !ok {
				return nil, protocol.ErrInvalid
			}
			edit = configEdit(key+".enabled", enabled)
		case "toggleTool":
			tool := strings.TrimSpace(stdio.Text(input["tool"]))
			if !ok || tool == "" {
				return nil, protocol.ErrInvalid
			}
			disabled := stdio.List(existing["disabled_tools"])
			names := []string{}
			for _, item := range disabled {
				if value := stdio.Text(item); value != "" && value != tool {
					names = append(names, value)
				}
			}
			if !enabled {
				names = append(names, tool)
			}
			edit = configEdit(key+".disabled_tools", names)
		default:
			return nil, protocol.ErrInvalid
		}
	}
	if _, err = p.writeCodexConfig(ctx, version, []object{edit}, true); err != nil {
		return nil, err
	}
	if _, err = call(p.client, ctx, "config/mcpServer/reload", object{}); err != nil {
		return nil, errors.New("已保存 MCP 配置，重载失败，请重试重载")
	}
	return object{"name": name, "reloaded": true}, nil
}

// Codex filters disabled tools out of the live inventory. Add a disabled
// entry for each configured exclusion so it can be re-enabled in the panel.
func appendDisabledTools(tools []object, config object) []object {
	for _, value := range stdio.List(config["disabled_tools"]) {
		name := stdio.Text(value)
		if name == "" {
			continue
		}
		if i := slices.IndexFunc(tools, func(t object) bool { return t["name"] == name }); i >= 0 {
			tools[i]["enabled"] = false
		} else {
			tools = append(tools, object{"name": name, "enabled": false})
		}
	}
	return tools
}
