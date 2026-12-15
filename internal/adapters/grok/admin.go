package grok

import (
	"context"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// normalizeMCPServers unwraps an x.ai/mcp/list reply into a []any of server
// entries, accepting three shapes: {servers:[…]} at the top level, an
// ExtMethodResult envelope {result:{servers:[…]}}, or a bare result array
// ({result:[…]}). Bare-string entries (server names) become {name: …};
// object entries pass through untouched.
func normalizeMCPServers(res map[string]any) []any {
	if res == nil {
		return nil
	}
	var raw []any
	if arr, ok := res["servers"].([]any); ok {
		raw = arr
	} else if r, ok := res["result"].(map[string]any); ok {
		if arr, ok := r["servers"].([]any); ok {
			raw = arr
		}
	} else if arr, ok := res["result"].([]any); ok {
		raw = arr
	}
	out := make([]any, 0, len(raw))
	for _, item := range raw {
		if item == nil {
			continue
		}
		if name, ok := item.(string); ok {
			out = append(out, map[string]any{"name": name})
			continue
		}
		out = append(out, item)
	}
	return out
}

// handleBilling — POST /api/extensions/grok/billing {sessionId?} → _x.ai/billing.
// sessionId defaults to the active session.
func (d *Driver) handleBilling(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	res, err := d.Billing(ctx, req.SessionID)
	if err != nil {
		return nil, &protocol.MethodError{Method: "_x.ai/billing", Err: err}
	}
	return map[string]any{"ok": true, "result": res}, nil
}

// handleTogglePlanMode — POST /api/extensions/grok/mode/toggle-plan {sessionId?} →
// _x.ai/toggle_plan_mode (sent as a fire-and-forget notification; the
// agent has no request branch for it). The frontend applies its local
// desired planMode, so a bare ok is the contract.
func (d *Driver) handleTogglePlanMode(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	if _, err := d.TogglePlanMode(ctx, req.SessionID); err != nil {
		return nil, &protocol.MethodError{Method: "_x.ai/toggle_plan_mode", Err: err}
	}
	return map[string]any{"ok": true}, nil
}

// handlePermissionsReset — POST /api/extensions/grok/mode/reset {sessionId?} →
// _x.ai/permissions/reset.
func (d *Driver) handlePermissionsReset(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	res, err := d.PermissionsReset(ctx, req.SessionID)
	if err != nil {
		return nil, &protocol.MethodError{Method: "_x.ai/permissions/reset", Err: err}
	}
	return map[string]any{"ok": true, "result": res}, nil
}

// handleMCPList — GET /api/extensions/grok/mcp/list → _x.ai/mcp/list. The agent's server
// registry is returned defensively normalized under {servers:[…]}.
func (d *Driver) handleMCPList(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	res, err := d.MCPList(ctx)
	if err != nil {
		return nil, &protocol.MethodError{Method: "_x.ai/mcp/list", Err: err}
	}
	return map[string]any{"ok": true, "servers": normalizeMCPServers(res)}, nil
}

// handleMCPToggle — POST /api/extensions/grok/mcp/toggle {name, enabled} → _x.ai/mcp/toggle.
func (d *Driver) handleMCPToggle(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Name    string `json:"name"`
		Enabled *bool  `json:"enabled"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.Name == "" || body.Enabled == nil {
		return nil, badRequest("需要 name 和 enabled")
	}
	res, err := d.MCPToggle(ctx, body.Name, *body.Enabled)
	if err != nil {
		return nil, &protocol.MethodError{Method: "_x.ai/mcp/toggle", Err: err}
	}
	return map[string]any{"ok": true, "result": res}, nil
}

// handleMCPAdd — POST /api/extensions/grok/mcp/add {server:{name, command, args?, env?}} →
// _x.ai/mcp/upsert. The server object is passed through verbatim — the
// agent is the authority on its schema — only server.name is validated
// host-side.
func (d *Driver) handleMCPAdd(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Server map[string]any `json:"server"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.Server == nil {
		return nil, badRequest("需要 server")
	}
	if name, _ := body.Server["name"].(string); name == "" {
		return nil, badRequest("需要 server.name")
	}
	res, err := d.MCPUpsert(ctx, body.Server)
	if err != nil {
		return nil, &protocol.MethodError{Method: "_x.ai/mcp/upsert", Err: err}
	}
	return map[string]any{"ok": true, "result": res}, nil
}

// handleMCPRemove — POST /api/extensions/grok/mcp/remove {name} → _x.ai/mcp/delete.
func (d *Driver) handleMCPRemove(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Name string `json:"name"`
	}
	if err := req.Decode(&body); err != nil || body.Name == "" {
		return nil, badRequest("需要 name")
	}
	res, err := d.MCPDelete(ctx, body.Name)
	if err != nil {
		return nil, &protocol.MethodError{Method: "_x.ai/mcp/delete", Err: err}
	}
	return map[string]any{"ok": true, "result": res}, nil
}

// handleMCPAuthTrigger — POST /api/extensions/grok/mcp/auth-trigger {name} →
// _x.ai/mcp/auth_trigger.
func (d *Driver) handleMCPAuthTrigger(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Name string `json:"name"`
	}
	if err := req.Decode(&body); err != nil || body.Name == "" {
		return nil, badRequest("需要 name")
	}
	res, err := d.MCPAuthTrigger(ctx, body.Name)
	if err != nil {
		return nil, &protocol.MethodError{Method: "_x.ai/mcp/auth_trigger", Err: err}
	}
	return map[string]any{"ok": true, "result": res}, nil
}

type modeBody struct {
	ModeID string `json:"modeId"`
}

func (d *Driver) handleSetMode(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body modeBody
	if err := req.Decode(&body); err != nil || body.ModeID == "" {
		return nil, badRequest("需要 modeId")
	}
	// Permission modes ride the x.ai/yolo_mode_changed notification (the
	// agent's ask/auto/always-approve channel, TUI parity) — session/set_mode
	// only understands the session-mode ids and would silently no-op on
	// normal/auto/always-approve. Session-mode ids use session/set_mode.
	switch body.ModeID {
	case "normal", "auto", "always-approve":
		if _, err := d.SetPermissionMode(ctx, body.ModeID); err != nil {
			return nil, &protocol.MethodError{Method: "set-permission-mode", Err: err}
		}
		return map[string]any{"ok": true}, nil
	case "always_approve", "yolo":
		return nil, badRequest("无效的权限模式")
	}
	res, err := d.SetMode(ctx, req.SessionID, body.ModeID)
	if err != nil {
		return nil, &protocol.MethodError{Method: "session/set-mode", Err: err}
	}
	return map[string]any{"ok": true, "result": res}, nil
}

// handleAgentRestart restarts the grok agent process on user request:
// kill the current process (if any), clear host state, boot a fresh agent
// and restore the last session. The host never restarts the agent on its
// own — this endpoint is the only restart path (assume the agent is
// reliable; failures surface as errors, and the user decides when to
// restart).
func (d *Driver) handleAgentRestart(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	// 重启是服务端状态操作，用独立超时而非 ctx：客户端中途断
	// 开不应取消重启流程 —— kill 之后 boot 失败会留下无进程状态。
	// 4 分钟 = acp 包 bootTimeout(2min) × 2，覆盖杀进程 + boot + 恢复。
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 4*time.Minute)
	defer cancel()
	if err := d.RestartAgent(ctx); err != nil {
		return nil, &protocol.HTTPError{Code: 500, Msg: err.Error()}
	}
	return map[string]any{"ok": true}, nil
}

// handleSessionPlan serves the session's plan.md body (plan 模式正文) —
// the file the TUI's /view-plan reads. {sessionId, cwd} → {ok, content};
// 没有 plan 文件时 content 为空串（FE 显示空态），不是错误。
func (d *Driver) handleSessionPlan(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Cwd string `json:"cwd"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if req.SessionID == "" || body.Cwd == "" {
		return nil, protocol.ErrInvalid
	}
	content, ok := d.SessionPlan(req.SessionID, body.Cwd)
	if !ok {
		content = ""
	}
	return map[string]any{"ok": true, "content": content}, nil
}

// handleSchedulerDelete deletes a scheduled task via x.ai/scheduler/delete.
// Body: {sessionId, taskId}.
func (d *Driver) handleSchedulerDelete(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		TaskID string `json:"taskId"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.TaskID == "" {
		return nil, badRequest("需要 taskId")
	}
	res, err := d.SchedulerDelete(ctx, req.SessionID, body.TaskID)
	if err != nil {
		return nil, &protocol.MethodError{Method: "scheduler/delete", Err: err}
	}
	return map[string]any{"ok": true, "result": res}, nil
}
