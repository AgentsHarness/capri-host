package grok

import (
	"context"
	"os"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// handleExtensions — GET /api/extensions/grok/plugins: the LOCAL extension inventory
// (~/.grok on disk), never routed through the agent. Missing/unreadable
// paths are skipped silently; the response is always 200 with
// {hooks:[], plugins:[], skills:[]}.
func (d *Driver) handleExtensions(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return map[string]any{"hooks": []any{}, "plugins": []any{}, "skills": []any{}}, nil
	}
	inventory := scanExtensions(home)
	for key, capability := range map[string]string{"hooks": capri.GrokHooks, "skills": capri.GrokSkills, "plugins": capri.GrokPlugins} {
		if !req.Capabilities[capability] {
			inventory[key] = []any{}
		}
	}
	return inventory, nil
}

// handleSettings — GET /api/extensions/grok/settings: every scalar config.toml table, keyed
// by its TOML path, except the custom-model definitions ([model],
// [model.<id>...]). A missing file yields {}. Writes go through
// POST /api/extensions/grok/settings (whitelist).
func (d *Driver) handleSettings(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	return d.settingsPayload(req.Capabilities), nil
}

type settingsUpdateBody struct {
	HunkTrackerMode       *string              `json:"hunk_tracker_mode"`
	CollapsedEditBlocks   *bool                `json:"collapsed_edit_blocks"`
	PageFlipOnSend        *bool                `json:"page_flip_on_send"`
	RememberToolApprovals *bool                `json:"remember_tool_approvals"`
	PermissionMode        *string              `json:"permission_mode"`
	FollowUpBehavior      *string              `json:"follow_up_behavior"`
	ToolCallDensity       *string              `json:"tool_call_density"`
	Toolset               *settingsToolsetBody `json:"toolset"`
}

// settingsToolsetBody is the writable subset of [toolset]: only
// ask_user_question.timeout_enabled / timeout_secs (validated against
// writableToolsetKeys). A `toolset` object with an unknown sub-table or
// key is rejected before any write.
type settingsToolsetBody struct {
	AskUserQuestion *map[string]any `json:"ask_user_question"`
}

// settingsBodyKeyKnown reports whether settingsUpdateBody declares the
// key. Kept in lockstep with the struct: a key missing here would be
// silently dropped by the JSON decode and look like a successful no-op.
func settingsBodyKeyKnown(key string) bool {
	switch key {
	case "collapsed_edit_blocks", "page_flip_on_send",
		"remember_tool_approvals", "permission_mode", "follow_up_behavior",
		"tool_call_density", "hunk_tracker_mode",
		"toolset":
		return true
	}
	return false
}

// settingsToolsetKeyKnown reports whether the [toolset.ask_user_question]
// sub-key is a declared writable key (lockstep with writableToolsetKeys).
// Kept as a server-side guard so unknown nested keys get an explicit 400
// instead of being silently dropped by the struct decode.
func settingsToolsetKeyKnown(key string) bool {
	switch key {
	case "timeout_enabled", "timeout_secs":
		return true
	}
	return false
}

// handleSettingsUpdate — POST /api/extensions/grok/settings: patch the FE-consumed [ui]
// scalars and the [toolset.ask_user_question] timeout pair into
// config.toml. Unknown keys get a 400 up front (the struct decode would
// otherwise drop them silently). Response is the same payload as GET.
func (d *Driver) handleSettingsUpdate(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var raw map[string]any
	if err := req.Decode(&raw); err != nil {
		return nil, badRequest("无效 JSON")
	}
	for k, v := range raw {
		if !settingsBodyKeyKnown(k) {
			return nil, badRequest("不允许的设置项 " + k)
		}
		if k == "toolset" {
			// Nested allowlist: only ask_user_question.{timeout_enabled,
			// timeout_secs}; anything else gets an explicit 400.
			ts, ok := v.(map[string]any)
			if !ok {
				return nil, badRequest("toolset 必须是对象")
			}
			for sk, sv := range ts {
				if sk != "ask_user_question" {
					return nil, badRequest("不允许的设置项 " + sk)
				}
				aq, ok := sv.(map[string]any)
				if !ok {
					return nil, badRequest("toolset.ask_user_question 必须是对象")
				}
				for ak := range aq {
					if !settingsToolsetKeyKnown(ak) {
						return nil, badRequest("不允许的设置项 " + ak)
					}
				}
			}
		}
	}
	var body settingsUpdateBody
	if err := req.Decode(&body); err != nil {
		return nil, badRequest("无效 JSON")
	}
	patch := map[string]any{}
	if body.HunkTrackerMode != nil {
		if !req.Capabilities[capri.GrokChanges] {
			return nil, protocol.ErrUnsupported
		}
		patch["hunk_tracker_mode"] = *body.HunkTrackerMode
	}
	if body.CollapsedEditBlocks != nil {
		patch["collapsed_edit_blocks"] = *body.CollapsedEditBlocks
	}
	if body.PageFlipOnSend != nil {
		patch["page_flip_on_send"] = *body.PageFlipOnSend
	}
	if body.RememberToolApprovals != nil {
		patch["remember_tool_approvals"] = *body.RememberToolApprovals
	}
	if body.PermissionMode != nil {
		if !req.Capabilities[capri.GrokMode] {
			return nil, protocol.ErrUnsupported
		}
		patch["permission_mode"] = *body.PermissionMode
	}
	if body.FollowUpBehavior != nil {
		patch["follow_up_behavior"] = *body.FollowUpBehavior
	}
	if body.ToolCallDensity != nil {
		patch["tool_call_density"] = *body.ToolCallDensity
	}
	toolsetPatch := map[string]any{}
	if body.Toolset != nil && body.Toolset.AskUserQuestion != nil {
		for k, v := range *body.Toolset.AskUserQuestion {
			// Values are re-validated (bool / 1–86400 int) by
			// acp.SetToolsetSettings before anything touches disk.
			toolsetPatch[k] = v
		}
	}
	if len(patch) == 0 && len(toolsetPatch) == 0 {
		return nil, badRequest("需要至少一个设置项")
	}
	if len(patch) > 0 {
		if err := d.SetUiSettings(patch); err != nil {
			return nil, badRequest(err.Error())
		}
	}
	if len(toolsetPatch) > 0 {
		if err := d.SetToolsetSettings(toolsetPatch); err != nil {
			return nil, badRequest(err.Error())
		}
	}
	out := d.settingsPayload(req.Capabilities)
	out["ok"] = true
	return out, nil
}

func (d *Driver) settingsTOMLPath() string {
	if p, err := d.ConfigTOMLPath(); err == nil && p != "" {
		return p
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".grok", "config.toml")
}

var settingsSectionCap = map[string]string{
	"models": capri.GrokModels, "mcp": capri.GrokMcp, "mcp_servers": capri.GrokMcp,
	"hooks": capri.GrokHooks, "plugins": capri.GrokPlugins, "skills": capri.GrokSkills,
	"workflows": capri.GrokWorkflows, "memory": capri.GrokMemory, "agents": capri.GrokAgents,
	"personas": capri.GrokPersonas,
}

func (d *Driver) settingsPayload(caps map[string]bool) map[string]any {
	path := d.settingsTOMLPath()
	if path == "" {
		return map[string]any{}
	}
	sections := parseConfigTOML(path)
	out := map[string]any{}
	for name, kv := range sections {
		// Custom-model tables carry API keys and are edited through the
		// 自定义模型 panel's own endpoints; [toolset.ask_user_question] is
		// folded into `toolset` below so it is not dumped twice.
		if isCustomModelTable(name) || name == "toolset.ask_user_question" || protocol.AccountOperation(name) || len(kv) == 0 {
			continue
		}
		root, _, _ := strings.Cut(name, ".")
		if root == "auth" || root == "credentials" || root == "oauth" || root == "env" {
			continue
		}
		if cap := settingsSectionCap[root]; cap != "" && !caps[cap] {
			continue
		}
		if name == "toolset" {
			// Copy: the ask_user_question merge below must not mutate the
			// parsed section map.
			merged := make(map[string]any, len(kv)+1)
			for k, v := range kv {
				merged[k] = v
			}
			out[name] = merged
			continue
		}
		out[name] = kv
	}
	// [toolset.ask_user_question] — exposed under `toolset` with ONLY the
	// two FE-consumed timeout scalars; the raw table is not dumped.
	if aq, ok := sections["toolset.ask_user_question"]; ok {
		filtered := map[string]any{}
		for _, k := range []string{"timeout_enabled", "timeout_secs"} {
			if v, has := aq[k]; has {
				filtered[k] = v
			}
		}
		if len(filtered) > 0 {
			ts, _ := out["toolset"].(map[string]any)
			if ts == nil {
				ts = map[string]any{}
			}
			ts["ask_user_question"] = filtered
			out["toolset"] = ts
		}
	}
	stdio.RedactConfig(out)
	return out
}

// isCustomModelTable reports whether a config.toml table path is a custom-model
// definition ([model] or [model.<id>...]). `[models]` is the catalog table and
// stays visible.
func isCustomModelTable(name string) bool {
	return name == "model" || strings.HasPrefix(name, "model.")
}
