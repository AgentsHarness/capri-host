package grok

import (
	"context"

	"github.com/AgentsHarness/capri-host/internal/grokapi"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// ── MCP（混合约定：read-resource/setup/call 为 camelCase wire，
//    auth-status/toggle-tool 为 snake wire，照 SPEC 表）────────────────

func (d *Driver) handleMCPReadResource(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Server string `json:"server"`
		URI    string `json:"uri"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.Server == "" || body.URI == "" {
		return nil, badRequest("需要 server 和 uri")
	}
	// camelCase wire：sessionId 空串让 XaiCall 填活动会话（走会话 MCP 池，
	// 与 /api/extensions/grok/mcp/list 同源）。省略该键会被 agent 当成「无会话 → agent 池」，
	// 热加载进会话的 HTTP 服务器（如 jxust-yqlx）会报 server not found。
	return d.xaiCall(ctx, "x.ai/mcp/read_resource", map[string]any{
		"sessionId": req.SessionID,
		"server":    body.Server,
		"uri":       body.URI,
	})
}

func (d *Driver) handleMCPAuthStatus(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	// wire 键为 session_id（必填），空则填活动会话。
	return d.xaiCall(ctx, "x.ai/mcp/auth_status", sessionKey(grokapi.WireSessionIDS, req.SessionID))
}

func (d *Driver) handleMCPSetup(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		ServerName string            `json:"serverName"`
		Values     map[string]string `json:"values"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.ServerName == "" || body.Values == nil {
		return nil, badRequest("需要 serverName 和 values")
	}
	// camelCase wire：sessionId / serverName / values。
	return d.xaiCall(ctx, "x.ai/mcp/setup", map[string]any{
		"sessionId":  req.SessionID,
		"serverName": body.ServerName,
		"values":     body.Values,
	})
}

func (d *Driver) handleMCPToggleTool(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		ServerName string `json:"serverName"`
		ToolName   string `json:"toolName"`

		Enabled *bool `json:"enabled"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.ServerName == "" || body.ToolName == "" || body.Enabled == nil {
		return nil, badRequest("需要 serverName、toolName 和 enabled")
	}
	// snake wire：session_id / server_name / tool_name / enabled。
	return d.xaiCall(ctx, "x.ai/mcp/toggle_tool", map[string]any{
		"session_id":  req.SessionID,
		"server_name": body.ServerName,
		"tool_name":   body.ToolName,
		"enabled":     *body.Enabled,
	})
}

func (d *Driver) handleMCPCall(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Server    string `json:"server"`
		ServerURL string `json:"serverUrl,omitempty"`
		Tool      string `json:"tool"`
		Arguments any    `json:"arguments,omitempty"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.Server == "" || body.Tool == "" {
		return nil, badRequest("需要 server 和 tool")
	}
	// camelCase wire：sessionId 空串让 XaiCall 填活动会话（走会话 MCP 池，
	// 与 /api/extensions/grok/mcp/list 同源）。省略该键会被 agent 当成「无会话 → agent 池」，
	// 热加载进会话的 HTTP 服务器会报 server not found。
	params := map[string]any{
		"sessionId": req.SessionID,
		"server":    body.Server,
		"tool":      body.Tool,
	}
	if body.ServerURL != "" {
		params["serverUrl"] = body.ServerURL
	}
	if body.Arguments != nil {
		params["arguments"] = body.Arguments
	}
	return d.xaiCall(ctx, "x.ai/mcp/call", params)
}
