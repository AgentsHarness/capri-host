package grok

import (
	"context"
	"errors"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func (d *Driver) subagentDetails(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var input struct {
		SubagentID  string
		WaitSeconds int
	}
	if req.Decode(&input) != nil || input.SubagentID == "" || input.WaitSeconds < 0 || input.WaitSeconds > 45 {
		return nil, protocol.ErrInvalid
	}
	data, err := d.nativeObject(ctx, "x.ai/subagent/get", map[string]any{
		"subagentId": input.SubagentID, "block": input.WaitSeconds > 0, "timeoutMs": input.WaitSeconds * 1000,
	})
	if err != nil {
		return nil, err
	}
	// The native lookup is process-wide, including finished children. Only
	// expose records that carry both the requested target and its parent.
	snapshot, _ := data["snapshot"].(map[string]any)
	if snapshot["parentSessionId"] != req.SessionID || snapshot["subagentId"] != input.SubagentID || snapshot["childSessionId"] == req.SessionID {
		return nil, protocol.ErrNotFound
	}
	delete(snapshot, "agentAddress")
	delete(snapshot, "agent_address")
	return map[string]any{"ok": true, "result": snapshot}, nil
}

func (d *Driver) system(write bool) protocol.ProviderHandler {
	return func(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
		var input struct{ Action string }
		if req.Decode(&input) != nil {
			return nil, protocol.ErrInvalid
		}
		if !write {
			if input.Action != "registries" {
				return d.cliAction(inspectSystem)(ctx, req)
			}
			state, err := d.nativeObject(ctx, "x.ai/debug/agent", map[string]any{})
			if err != nil {
				return nil, err
			}
			return map[string]any{"ok": true, "result": stdio.RedactConfig(state["registries"])}, nil
		}
		if input.Action != "armCompact" {
			return d.cliAction(manageSystem)(ctx, req)
		}
		return d.attached(func(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
			return d.objectReply(ctx, "x.ai/debug/arm_auto_compact", sessionKey("sessionId", req.SessionID))
		})(ctx, req)
	}
}

// CLI installation, validation, and release options coexist with the live
// session registry. Grok's registry is authoritative for loaded components.
func (d *Driver) plugins(write bool) protocol.ProviderHandler {
	return func(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
		var input struct {
			Action, Path, Source string
			Force                bool
		}
		if req.Decode(&input) != nil {
			return nil, protocol.ErrInvalid
		}
		var method string
		p := sessionKey("sessionId", req.SessionID)
		if !write {
			switch input.Action {
			case "loaded":
				method = "x.ai/plugins/list"
			case "market":
				method = "x.ai/marketplace/list"
			case "bundle":
				method = "x.ai/bundle/status"
			default:
				return d.cliAction(inspectPlugin)(ctx, req)
			}
		} else {
			switch input.Action {
			case "reload":
				method = "x.ai/plugins/reload"
			case "syncBundle":
				method = "x.ai/bundle/sync"
				p["force"] = input.Force
			case "addPath", "removePath":
				if !stdio.Positional(input.Path) {
					return nil, protocol.ErrInvalid
				}
				if !filepath.IsAbs(input.Path) {
					input.Path = filepath.Join(req.SessionCwd, input.Path)
				}
				op := "add"
				if input.Action == "removePath" {
					op = "remove"
				}
				method = "x.ai/plugins/action"
				p["action"] = map[string]any{"type": op, "path": input.Path}
			case "marketInstall", "marketUpdate", "marketUninstall":
				if !stdio.Positional(input.Source) || !filepath.IsLocal(input.Path) {
					return nil, protocol.ErrInvalid
				}
				method = "x.ai/marketplace/action"
				op := strings.ToLower(strings.TrimPrefix(input.Action, "market"))
				p["action"] = map[string]any{"type": op, "source_url_or_path": input.Source, "plugin_relative_path": input.Path}
			default:
				return d.cliAction(managePlugin)(ctx, req)
			}
		}
		release, err := d.ReserveSessionAction(ctx, req.SessionID, req.SessionCwd)
		if err != nil {
			return nil, err
		}
		defer release()
		result, err := d.nativeObject(ctx, method, p)
		if err != nil {
			return nil, err
		}
		stdio.RedactConfig(result)
		if status, _ := result["status"].(string); status != "" && status != "success" {
			if msg, _ := result["message"].(string); msg != "" {
				return nil, errors.New(msg)
			}
			return nil, protocol.ErrConflict
		}
		return map[string]any{"ok": true, "result": result}, nil
	}
}

// The native environment DTO also contains setup scripts, arbitrary
// environment variables and secret inputs. Only return public metadata.
func environmentSummary(raw any) map[string]any {
	row, _ := raw.(map[string]any)
	if nested, ok := row["environment"].(map[string]any); ok {
		row = nested
	}
	out := map[string]any{}
	for _, k := range []string{"environmentId", "name", "description", "repository", "defaultBranch", "containerImage", "workspaceDirectory", "cachingEnabled", "internetEnabled", "createTime", "modifyTime", "cachedCommitSha", "requestedCpus", "requestedMemoryBytes", "requestedDiskBytes", "requestedGpus"} {
		if v := row[k]; v != nil {
			switch value := v.(type) {
			case string:
				out[k] = stdio.RedactText(value)
			case float64, bool:
				out[k] = v
			}
		}
	}
	return out
}

func (d *Driver) cloud(write bool) protocol.ProviderHandler {
	return func(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
		var input struct {
			Action, EnvironmentID, SandboxID                                          string
			Name, Description, Repository, DefaultBranch, ContainerImage, SetupScript *string
		}
		if req.Decode(&input) != nil {
			return nil, protocol.ErrInvalid
		}
		p := map[string]any{}
		if !write {
			if input.Action != "list" {
				return nil, protocol.ErrInvalid
			}
			result, err := d.nativeObject(ctx, "x.ai/cloud/env/list", p)
			if err != nil {
				return nil, err
			}
			envs, ok := result["environments"].([]any)
			if !ok {
				return nil, protocol.ErrConflict
			}
			for i, row := range envs {
				envs[i] = environmentSummary(row)
			}
			return map[string]any{"ok": true, "result": envs}, nil
		}
		if input.Action == "terminate" {
			if strings.TrimSpace(input.SandboxID) == "" {
				return nil, protocol.ErrInvalid
			}
			return d.objectReply(ctx, "x.ai/cloud/terminate", map[string]any{"sandbox_id": input.SandboxID})
		}
		if input.Action != "create" && strings.TrimSpace(input.EnvironmentID) == "" {
			return nil, protocol.ErrInvalid
		}
		if input.Action == "delete" {
			return d.objectReply(ctx, "x.ai/cloud/env/delete", map[string]any{"environment_id": input.EnvironmentID})
		}
		for k, v := range map[string]*string{"name": input.Name, "description": input.Description, "repository": input.Repository, "default_branch": input.DefaultBranch, "container_image": input.ContainerImage, "setup_script": input.SetupScript} {
			if v != nil {
				p[k] = *v
			}
		}
		if len(p) == 0 {
			return nil, protocol.ErrInvalid
		}
		var method string
		switch input.Action {
		case "create":
			method = "x.ai/cloud/env/create"
		case "update":
			method = "x.ai/cloud/env/update"
			p["environment_id"] = input.EnvironmentID
		default:
			return nil, protocol.ErrInvalid
		}
		result, err := d.nativeObject(ctx, method, p)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "result": environmentSummary(result["environment"])}, nil
	}
}
