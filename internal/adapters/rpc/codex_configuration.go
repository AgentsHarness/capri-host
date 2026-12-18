package rpc

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// General settings cannot bypass separate MCP, plugin, hook and provider
// grants. Keep authentication and account layers out of this view.
var codexPreferenceKeys = []string{
	"model", "review_model", "model_context_window", "model_auto_compact_token_limit", "model_auto_compact_token_limit_scope",
	"model_reasoning_effort", "model_reasoning_summary", "model_verbosity", "plan_mode_reasoning_effort", "service_tier",
	"approval_policy", "approvals_reviewer", "sandbox_mode", "sandbox_workspace_write", "permissions", "default_permissions",
	"web_search", "personality", "developer_instructions", "compact_prompt", "project_root_markers", "project_doc_max_bytes",
	"project_doc_fallback_filenames", "include_environment_context", "allow_login_shell", "thread_unload_delay_secs", "history",
	"check_for_update_on_startup", "hide_agent_reasoning", "tools", "tui", "analytics", "windows",
}

func (p *peer) configSnapshot(ctx context.Context) (object, string, error) {
	result, err := call(p.client, ctx, "config/read", object{"cwd": p.cwd, "includeLayers": true})
	if err != nil {
		return nil, "", err
	}
	if stdio.Map(result["config"]) == nil {
		return nil, "", protocol.ErrConflict
	}
	for _, entry := range stdio.List(result["layers"]) {
		layer := stdio.Map(entry)
		if stdio.Map(layer["name"])["type"] == "user" {
			return result, stdio.Text(layer["version"]), nil
		}
	}
	return result, "", nil
}

func configEdit(key string, value any) object {
	return object{"keyPath": key, "mergeStrategy": "replace", "value": value}
}

func (p *peer) writeCodexConfig(ctx context.Context, version string, edits []object, reload bool) (object, error) {
	params := object{"edits": edits, "reloadUserConfig": reload}
	method := "config/batchWrite"
	if len(edits) == 1 && !reload {
		method = "config/value/write"
		params = edits[0]
	}
	if version != "" {
		params["expectedVersion"] = version
	}
	result, err := call(p.client, ctx, method, params)
	if err != nil {
		return nil, err
	}
	if result["status"] != "ok" {
		return nil, errors.New("已写入用户配置，但更高优先级的配置覆盖了该项")
	}
	p.invalidatePreview()
	return fields(result, "version", "status"), nil
}

func (p *peer) invalidatePreview() {
	p.driver.previewMu.Lock()
	p.driver.previewAt = time.Time{}
	p.driver.previewMu.Unlock()
}

func (p *peer) readCodexConfig(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "read":
		result, version, err := p.configSnapshot(ctx)
		if err != nil {
			return nil, err
		}
		out := object{"config": fields(stdio.Map(result["config"]), codexPreferenceKeys...), "version": version}
		if input["includeLayers"] == true {
			layers := []object{}
			for _, raw := range stdio.List(result["layers"]) {
				layer := stdio.Map(raw)
				layers = append(layers, object{"source": stdio.Map(layer["name"])["type"], "version": layer["version"], "config": fields(stdio.Map(layer["config"]), codexPreferenceKeys...)})
			}
			out["layers"] = layers
		}
		return stdio.RedactConfig(out), nil
	case "requirements":
		result, err := call(p.client, ctx, "configRequirements/read", object{})
		if err != nil {
			return nil, err
		}
		policy := fields(stdio.Map(result["requirements"]), "allowedApprovalPolicies", "allowedApprovalsReviewers", "allowedSandboxModes", "allowedWebSearchModes", "allowManagedHooksOnly", "enforceResidency", "featureRequirements", "network")
		return stdio.RedactConfig(policy), nil
	case "permissions":
		params := fields(input, "cursor", "limit")
		params["cwd"] = p.cwd
		return call(p.client, ctx, "permissionProfile/list", params)
	case "features":
		result, err := p.threadCall(ctx, "experimentalFeature/list", fields(input, "cursor", "limit"))
		if err != nil {
			return nil, err
		}
		result["data"] = slices.DeleteFunc(stdio.List(result["data"]), func(row any) bool {
			return accountFeature(stdio.Text(stdio.Map(row)["name"]))
		})
		return result, nil
	}
	return nil, protocol.ErrInvalid
}

func accountFeature(key string) bool {
	return protocol.AccountOperation(key) || key == "analytics_plan_history"
}

func accountSetting(value any) bool {
	switch item := value.(type) {
	case object:
		for key, child := range item {
			if accountFeature(key) || accountSetting(child) {
				return true
			}
		}
	case []any:
		return slices.ContainsFunc(item, accountSetting)
	}
	return false
}

func (p *peer) changeCodexConfig(ctx context.Context, input object) (any, error) {
	if actionName(input) == "features" {
		settings := stdio.Map(input["enablement"])
		if len(settings) == 0 {
			return nil, protocol.ErrInvalid
		}
		for k, v := range settings {
			if _, ok := v.(bool); !ok || strings.ContainsAny(k, ". ") || k == "" || accountFeature(k) {
				return nil, protocol.ErrInvalid
			}
		}
		return call(p.client, ctx, "experimentalFeature/enablement/set", object{"enablement": settings})
	}
	var edits []object
	switch actionName(input) {
	case "set":
		edits = []object{input}
	case "batch":
		for _, value := range stdio.List(input["edits"]) {
			edits = append(edits, stdio.Map(value))
		}
	default:
		return nil, protocol.ErrInvalid
	}
	if len(edits) == 0 {
		return nil, protocol.ErrInvalid
	}
	for i, edit := range edits {
		key := stdio.Text(edit["keyPath"])
		_, present := edit["value"]
		if !present || !slices.Contains(codexPreferenceKeys, key) || accountSetting(edit["value"]) {
			return nil, protocol.ErrInvalid
		}
		edits[i] = configEdit(key, edit["value"])
		if edit["mergeStrategy"] == "upsert" {
			edits[i]["mergeStrategy"] = "upsert"
		}
	}
	return p.writeCodexConfig(ctx, stdio.Text(input["expectedVersion"]), edits, input["reloadUserConfig"] != false)
}

func (p *peer) readCodexProviders(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "list":
		result, err := call(p.client, ctx, "modelProvider/list", object{})
		if err != nil {
			return nil, err
		}
		rows := []object{}
		for _, raw := range stdio.List(result["data"]) {
			provider := stdio.Map(raw)
			row := fields(provider, "id", "name", "baseUrl", "canEdit")
			row["type"] = stdio.Map(provider["settings"])["type"]
			rows = append(rows, row)
		}
		return stdio.RedactConfig(object{"data": rows, "defaultProviderId": result["defaultProviderId"], "canChangeDefault": result["canChangeDefault"]}), nil
	case "capabilities":
		result, err := call(p.client, ctx, "modelProvider/capabilities/read", object{})
		return stdio.RedactConfig(result), err
	}
	return nil, protocol.ErrInvalid
}

func (p *peer) changeCodexProviders(ctx context.Context, input object) (any, error) {
	params := fields(input, "providerId")
	var method string
	switch actionName(input) {
	case "default":
		method = "modelProvider/default/set"
	case "customGateway", "bedrock", "gcp":
		method = "modelProvider/config/write"
		settings := fields(input, "name", "providerId", "baseUrl", "envKey", "profile", "region", "location", "projectId", "credentialFile")
		settings["type"] = input["action"]
		params = object{"settings": settings}
	default:
		return nil, protocol.ErrInvalid
	}
	result, err := call(p.client, ctx, method, params)
	if err != nil {
		return nil, err
	}
	p.invalidatePreview()
	return stdio.RedactConfig(result), nil
}
