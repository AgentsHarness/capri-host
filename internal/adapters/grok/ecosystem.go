package grok

import (
	"context"
	"os"

	"github.com/AgentsHarness/capri-host/internal/grokapi"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (d *Driver) handleSkillsList(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	cwd := req.Cwd
	if req.SessionID != "" {
		cwd = req.SessionCwd
		if cwd == "" {
			return nil, protocol.ErrNotFound
		}
	}
	if cwd == "" {
		cwd = d.Snapshot().Cwd
	}
	if cwd == "" {
		if wd, err := os.Getwd(); err == nil {
			cwd = wd
		}
	}
	params := map[string]any{"cwd": cwd}
	if req.SessionID != "" {
		params["sessionId"] = req.SessionID
	}
	return d.xaiCall(ctx, "x.ai/skills/list", params)
}

func (d *Driver) handleSkillsToggle(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		capri.Target
		Name    string `json:"name"`
		Enabled *bool  `json:"enabled"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if req.SessionID != "" {
		body.Cwd = req.SessionCwd
		if body.Cwd == "" {
			return nil, protocol.ErrNotFound
		}
	}
	if body.Name == "" || body.Enabled == nil {
		return nil, badRequest("需要 name 和 enabled")
	}
	params := map[string]any{"name": body.Name, "enabled": *body.Enabled}
	if body.Cwd != "" {
		params["cwd"] = body.Cwd
	}
	return d.xaiCall(ctx, "x.ai/skills/toggle", params)
}

// handleSkillsAdd — {path?, name?, cwd?}：grok 侧 SkillsAddRequest 要求必须有 path。
// 客户端如果只传 name，支持映射为 path；无 path 或 name 时返回 400。
func (d *Driver) handleSkillsAdd(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Path string `json:"path"`
		Name string `json:"name"`
		Cwd  string `json:"cwd"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	pathVal := body.Path
	if pathVal == "" && body.Name != "" {
		pathVal = body.Name
	}
	if pathVal == "" {
		return nil, badRequest("需要 path 或 name")
	}
	params := map[string]any{"path": pathVal}
	if body.Cwd != "" {
		params["cwd"] = body.Cwd
	}
	return d.xaiCall(ctx, "x.ai/skills/add", params)
}

// handleSkillsRemove — {name}；grok 侧 SkillsRemoveRequest 的 wire 键为 path，
// 这里把 name 映射为 path。
func (d *Driver) handleSkillsRemove(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Name string `json:"name"`
		Cwd  string `json:"cwd"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.Name == "" {
		return nil, badRequest("需要 name")
	}
	params := map[string]any{"path": body.Name}
	if body.Cwd != "" {
		params["cwd"] = body.Cwd
	}
	return d.xaiCall(ctx, "x.ai/skills/remove", params)
}

func (d *Driver) handleSkillsRefreshBaseline(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	return d.xaiCall(ctx, "x.ai/skills/refresh-baseline", map[string]any{})
}

func (d *Driver) handleHooksList(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	return d.xaiCall(ctx, "x.ai/hooks/list", sessionKey(grokapi.WireSessionID, req.SessionID))
}

func (d *Driver) handleHooksAction(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Action any `json:"action"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.Action == nil {
		return nil, badRequest("需要 action")
	}
	params := sessionKey(grokapi.WireSessionID, req.SessionID)
	params["action"] = body.Action
	return d.xaiCall(ctx, "x.ai/hooks/action", params)
}

func (d *Driver) handleWorkflowsList(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	return d.xaiCall(ctx, "x.ai/workflows/list", sessionKey(grokapi.WireSessionID, req.SessionID))
}

// ── 技能（x.ai/skills/reset、config）──────────────────────────────────

// handleSkillsReset — POST /api/extensions/grok/skills/reset {cwd?} →
// x.ai/skills/reset（cwd 缺省 "."）。
func (d *Driver) handleSkillsReset(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Cwd string `json:"cwd,omitempty"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	params := map[string]any{}
	if body.Cwd != "" {
		params["cwd"] = body.Cwd
	}
	return d.xaiCall(ctx, "x.ai/skills/reset", params)
}

// handleSkillsConfig — POST /api/extensions/grok/skills/config {cwd?} →
// x.ai/skills/config（cwd 缺省 "."）。
func (d *Driver) handleSkillsConfig(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Cwd string `json:"cwd,omitempty"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	params := map[string]any{}
	if body.Cwd != "" {
		params["cwd"] = body.Cwd
	}
	return d.xaiCall(ctx, "x.ai/skills/config", params)
}
