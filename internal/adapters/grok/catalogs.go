package grok

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/grokapi"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// SessionExtensions combines the bridge's Grok-only session operations (memory,
// recap) with Grok's unified /api/session/catalog/* implementations.
func (d *Driver) SessionExtensions() []protocol.Extension {
	var actions []protocol.Extension
	if d.Bridge != nil {
		actions = append(actions, d.Bridge.SessionExtensions()...)
	}
	return append(actions,
		protocol.Extension{Name: "mcp/list", Capability: capri.CatalogMcp, RuntimeScoped: true, Timeout: 20 * time.Second, Run: d.catalogMcpList},
		protocol.Extension{Name: "mcp/manage", Capability: capri.CatalogMcpManage, Timeout: 20 * time.Second, Run: d.catalogMcpManage},
		protocol.Extension{Name: "plugins/list", Capability: capri.CatalogPlugins, RuntimeScoped: true, Timeout: 15 * time.Second, Run: d.catalogPluginsList},
		protocol.Extension{Name: "skills/list", Capability: capri.CatalogSkills, RuntimeScoped: true, Timeout: 20 * time.Second, Run: d.catalogSkillsList},
		protocol.Extension{Name: "skills/manage", Capability: capri.CatalogSkillsManage, Timeout: 20 * time.Second, Run: d.catalogSkillsManage},
		protocol.Extension{Name: "hooks/list", Capability: capri.CatalogHooks, RuntimeScoped: true, Timeout: 20 * time.Second, Run: d.catalogHooksList},
		protocol.Extension{Name: "hooks/manage", Capability: capri.CatalogHooksManage, Timeout: 20 * time.Second, Run: d.catalogHooksManage},
		protocol.Extension{Name: "agents/list", Capability: capri.CatalogAgents, RuntimeScoped: true, Timeout: 15 * time.Second, Run: d.catalogAgentsList},
		protocol.Extension{Name: "agents/manage", Capability: capri.CatalogAgentsManage, RuntimeScoped: true, Timeout: 15 * time.Second, Run: d.catalogAgentsManage},
		protocol.Extension{Name: "workflows/list", Capability: capri.CatalogWorkflows, RuntimeScoped: true, Timeout: 20 * time.Second, Run: d.catalogWorkflowsList},
		protocol.Extension{Name: "changes", Capability: capri.CatalogChanges, Timeout: 20 * time.Second, Run: d.catalogChanges},
	)
}

// Grok can report a failed operation inside a successful JSON-RPC result.
// Check each envelope before accepting the inner object or list.
func nativeResult(raw any) (any, error) {
	for {
		obj, ok := raw.(map[string]any)
		if !ok {
			if list, ok := raw.([]any); ok {
				return list, nil
			}
			return nil, protocol.ErrConflict
		}
		if failure := obj["error"]; failure != nil && failure != false && failure != "" {
			if detail, ok := failure.(map[string]any); ok && detail["message"] != nil {
				failure = detail["message"]
			}
			return nil, &protocol.RPCError{Msg: stdio.RedactText(fmt.Sprint(failure))}
		}
		if obj["success"] == false || obj["ok"] == false || obj["cancelled"] == true {
			return nil, protocol.ErrConflict
		}
		next, wrapped := obj["result"]
		if !wrapped {
			return obj, nil
		}
		raw = next
	}
}

func nativeList(raw any, key string) ([]any, error) {
	value, err := nativeResult(raw)
	if err != nil {
		return nil, err
	}
	if obj, ok := value.(map[string]any); ok {
		value = obj[key]
	}
	list, ok := value.([]any)
	if !ok {
		return nil, protocol.ErrConflict
	}
	return list, nil
}

func nativeObject(raw any) (map[string]any, error) {
	value, err := nativeResult(raw)
	if err != nil {
		return nil, err
	}
	obj, ok := value.(map[string]any)
	if !ok {
		return nil, protocol.ErrConflict
	}
	return obj, nil
}

// Hooks and workflows need a resident actor. Only a runtime-scoped read
// can reach this helper without an explicit session.
func (d *Driver) sessionCatalogCall(ctx context.Context, src protocol.HistorySource, method string, params map[string]any) (any, error) {
	if src.NativeID == "" {
		src.NativeID = d.ActiveSessionID()
		state := d.SessionStateOf(src.NativeID)
		if state == nil {
			return nil, protocol.ErrNotFound
		}
		src.Cwd = state.Cwd
	}
	release, err := d.ReserveSessionAction(ctx, src.NativeID, src.Cwd)
	if err != nil {
		return nil, err
	}
	defer release()
	params[grokapi.WireSessionID] = src.NativeID
	raw, err := d.XaiCall(ctx, method, params)
	if err != nil {
		return nil, &protocol.MethodError{Method: "_" + method, Err: err}
	}
	return raw, nil
}

func boolPtr(v bool) *bool { return &v }

func intPtr(v int) *int { return &v }

func int64Ptr(v int64) *int64 { return &v }

func asIntVal(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case float64:
		return int(n), true
	}
	return 0, false
}

func (d *Driver) resolvedCwd(src protocol.HistorySource) string {
	if src.Cwd != "" {
		return src.Cwd
	}
	if cwd := d.Snapshot().Cwd; cwd != "" {
		return cwd
	}
	if wd, err := os.Getwd(); err == nil {
		return wd
	}
	return ""
}

func (d *Driver) catalogMcpList(ctx context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	res, err := d.MCPList(ctx, src)
	if err != nil {
		return nil, err
	}
	rawServers, err := normalizeMCPServers(res)
	if err != nil {
		return nil, err
	}
	out := make([]capri.CatalogMcpServer, 0, len(rawServers))
	for _, item := range rawServers {
		row, ok := item.(map[string]any)
		if !ok {
			continue
		}
		name := stdio.Text(row["name"])
		if name == "" {
			continue
		}
		sess := stdio.Map(row["session"])
		rawTools := stdio.List(sess["tools"])
		if rawTools == nil {
			rawTools = stdio.List(row["tools"])
		}
		tools := make([]capri.CatalogMcpTool, 0, len(rawTools))
		for _, rawTool := range rawTools {
			t := stdio.Map(rawTool)
			tName := stdio.Text(t["name"])
			if tName == "" {
				continue
			}
			tool := capri.CatalogMcpTool{
				Name:        tName,
				DisplayName: stdio.Text(t["displayName"]),
				Description: stdio.Text(t["description"]),
			}
			if enabled, ok := t["enabled"].(bool); ok {
				tool.Enabled = boolPtr(enabled)
			}
			if schema := stdio.Map(t["inputSchema"]); schema != nil {
				tool.InputSchema = schema
			}
			tools = append(tools, tool)
		}
		srv := capri.CatalogMcpServer{
			Name:          name,
			DisplayName:   stdio.Text(row["displayName"]),
			Source:        stdio.Text(row["source"]),
			SourceLabel:   stdio.Text(row["sourceLabel"]),
			Status:        stdio.Text(row["status"]),
			AuthRequired:  sess["authRequired"] == true,
			SetupRequired: sess["setupRequired"] == true,
			Tools:         tools,
		}
		if srv.Status == "" {
			srv.Status = stdio.Text(sess["status"])
		}
		if enabled, ok := row["enabled"].(bool); ok {
			srv.Enabled = boolPtr(enabled)
		} else if enabled, ok := sess["enabled"].(bool); ok {
			srv.Enabled = boolPtr(enabled)
		}
		if tc, ok := asIntVal(row["toolCount"]); ok {
			srv.ToolCount = intPtr(tc)
		} else if tc, ok := asIntVal(sess["toolCount"]); ok {
			srv.ToolCount = intPtr(tc)
		}
		out = append(out, srv)
	}
	return out, nil
}

func (d *Driver) catalogMcpManage(ctx context.Context, src protocol.HistorySource, raw json.RawMessage) (any, error) {
	var body struct {
		Action  string `json:"action"`
		Name    string `json:"name"`
		Tool    string `json:"tool"`
		Enabled *bool  `json:"enabled"`
	}
	if len(raw) > 0 && json.Unmarshal(raw, &body) != nil {
		return nil, protocol.ErrInvalid
	}
	if body.Name == "" || body.Enabled == nil {
		return nil, badRequest("需要 name 和 enabled")
	}
	switch body.Action {
	case "toggle":
		body.Tool = ""
	case "toggleTool":
		if body.Tool == "" {
			return nil, badRequest("需要 tool")
		}
	default:
		return nil, protocol.ErrInvalid
	}
	res, err := d.MCPToggle(ctx, src, body.Name, body.Tool, *body.Enabled)
	if err != nil {
		return nil, err
	}
	result, err := nativeObject(res)
	if err != nil {
		return nil, err
	}
	if result["ok"] != true && result["success"] != true {
		return nil, protocol.ErrConflict
	}
	return result, nil
}

func (d *Driver) catalogPluginsList(_ context.Context, _ protocol.HistorySource, _ json.RawMessage) (any, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return []capri.CatalogPlugin{}, nil
	}
	rawPlugins := scanPlugins(filepath.Join(home, ".grok"))
	out := make([]capri.CatalogPlugin, 0, len(rawPlugins))
	for _, row := range rawPlugins {
		name := stdio.Text(row["name"])
		if name == "" {
			continue
		}
		p := capri.CatalogPlugin{
			Name:   name,
			Source: stdio.Text(row["source"]),
		}
		if enabled, ok := row["enabled"].(bool); ok {
			p.Enabled = boolPtr(enabled)
		}
		out = append(out, p)
	}
	return out, nil
}

func (d *Driver) catalogSkillsList(ctx context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	params := map[string]any{"cwd": d.resolvedCwd(src)}
	if src.NativeID != "" {
		params["sessionId"] = src.NativeID
	}
	raw, err := d.XaiCall(ctx, "x.ai/skills/list", params)
	if err != nil {
		return nil, &protocol.MethodError{Method: "_x.ai/skills/list", Err: err}
	}
	list, err := nativeList(raw, "skills")
	if err != nil {
		return nil, err
	}
	out := make([]capri.CatalogSkill, 0, len(list))
	for _, item := range list {
		s := stdio.Map(item)
		name := stdio.Text(s["name"])
		if name == "" {
			continue
		}
		row := capri.CatalogSkill{
			Name:        name,
			Source:      "skill",
			Scope:       stdio.Text(s["scope"]),
			Description: stdio.Text(s["description"]),
			ArgHint:     stdio.Text(s["argument_hint"]),
		}
		if row.ArgHint == "" {
			row.ArgHint = stdio.Text(s["argHint"])
		}
		if q := stdio.Text(s["qualifiedName"]); q != "" {
			row.QualifiedName = q
		} else if pluginName := stdio.Text(s["plugin_name"]); pluginName != "" {
			row.QualifiedName = pluginName + ":" + name
		}
		if enabled, ok := s["enabled"].(bool); ok {
			row.Enabled = boolPtr(enabled)
		}
		invocable := s["user_invocable"] != false && s["userInvocable"] != false
		row.UserInvocable = boolPtr(invocable)
		out = append(out, row)
	}
	return out, nil
}

func (d *Driver) catalogSkillsManage(ctx context.Context, src protocol.HistorySource, raw json.RawMessage) (any, error) {
	var body struct {
		Name    string `json:"name"`
		Enabled *bool  `json:"enabled"`
	}
	if len(raw) > 0 && json.Unmarshal(raw, &body) != nil {
		return nil, protocol.ErrInvalid
	}
	if body.Name == "" || body.Enabled == nil {
		return nil, badRequest("需要 name 和 enabled")
	}
	if src.NativeID == "" || src.Cwd == "" {
		return nil, protocol.ErrInvalid
	}
	params := map[string]any{"name": body.Name, "enabled": *body.Enabled, "cwd": src.Cwd}
	reply, err := d.XaiCall(ctx, "x.ai/skills/toggle", params)
	if err != nil {
		return nil, &protocol.MethodError{Method: "_x.ai/skills/toggle", Err: err}
	}
	skills, err := nativeList(reply, "skills")
	if err != nil {
		return nil, err
	}
	// Grok stores one disabled-name list across scopes.
	found := false
	for _, item := range skills {
		skill := stdio.Map(item)
		if skill["name"] == body.Name {
			if skill["enabled"] != *body.Enabled {
				return nil, protocol.ErrConflict
			}
			found = true
		}
	}
	if !found {
		return nil, protocol.ErrConflict
	}
	return map[string]any{"enabled": *body.Enabled}, nil
}

func (d *Driver) catalogHooksList(ctx context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	raw, err := d.sessionCatalogCall(ctx, src, "x.ai/hooks/list", map[string]any{})
	if err != nil {
		return nil, err
	}
	obj, err := nativeObject(raw)
	if err != nil {
		return nil, err
	}
	rawHooks, ok := obj["hooks"].([]any)
	if !ok {
		return nil, protocol.ErrConflict
	}
	hooks := make([]capri.CatalogHook, 0, len(rawHooks))
	for _, item := range rawHooks {
		h := stdio.Map(item)
		name := stdio.Text(h["name"])
		if name == "" {
			continue
		}
		row := capri.CatalogHook{
			Name:        name,
			Event:       stdio.Text(h["event"]),
			HandlerType: stdio.Text(h["handlerType"]),
			Matcher:     stdio.Text(h["matcher"]),
			Command:     stdio.Text(h["command"]),
			URL:         stdio.Text(h["url"]),
			SourceDir:   stdio.Text(h["sourceDir"]),
			Disabled:    h["disabled"] == true,
			Pinned:      h["pinned"] == true,
		}
		if ms, ok := asIntVal(h["timeoutMs"]); ok && ms > 0 {
			row.TimeoutMs = int64Ptr(int64(ms))
		}
		hooks = append(hooks, row)
	}
	out := capri.CatalogHooksPayload{Hooks: hooks}
	if trusted, ok := obj["projectTrusted"].(bool); ok {
		out.ProjectTrusted = boolPtr(trusted)
	}
	if errs := stdio.List(obj["loadErrors"]); len(errs) > 0 {
		out.LoadErrors = make([]string, 0, len(errs))
		for _, e := range errs {
			out.LoadErrors = append(out.LoadErrors, fmt.Sprint(e))
		}
	}
	return out, nil
}

func (d *Driver) catalogHooksManage(ctx context.Context, src protocol.HistorySource, raw json.RawMessage) (any, error) {
	var body struct {
		Action  string `json:"action"`
		Name    string `json:"name"`
		Enabled *bool  `json:"enabled"`
	}
	if len(raw) > 0 && json.Unmarshal(raw, &body) != nil {
		return nil, protocol.ErrInvalid
	}
	var hookAction map[string]any
	switch body.Action {
	case "reload":
		hookAction = map[string]any{"type": "reload"}
	case "toggle":
		if body.Name == "" || body.Enabled == nil {
			return nil, badRequest("需要 name 和 enabled")
		}
		actionType := "disable"
		if *body.Enabled {
			actionType = "enable"
		}
		hookAction = map[string]any{"type": actionType, "hook_name": body.Name}
	default:
		return nil, protocol.ErrInvalid
	}
	if src.NativeID == "" {
		return nil, protocol.ErrInvalid
	}
	reply, err := d.sessionCatalogCall(ctx, src, "x.ai/hooks/action", map[string]any{"action": hookAction})
	if err != nil {
		return nil, err
	}
	outcome, err := nativeObject(reply)
	if err != nil {
		return nil, err
	}
	if outcome["status"] != "success" {
		if message := stdio.Text(outcome["message"]); message != "" {
			return nil, &protocol.RPCError{Msg: stdio.RedactText(message)}
		}
		return nil, protocol.ErrConflict
	}
	return outcome, nil
}

func (d *Driver) catalogAgentsList(_ context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	dir, err := d.grokDir()
	if err != nil {
		return nil, &protocol.HTTPError{Code: 500, Msg: err.Error()}
	}
	rows, _ := listAgents(dir, src.Cwd)
	out := make([]capri.CatalogAgent, 0, len(rows))
	for _, r := range rows {
		out = append(out, capri.CatalogAgent{
			Name:            r.Name,
			Description:     r.Description,
			Scope:           r.Scope,
			Path:            r.Path,
			Enabled:         r.Enabled,
			Builtin:         r.Builtin,
			IsDefault:       r.IsDefault,
			Model:           r.Model,
			Effort:          r.Effort,
			PromptMode:      r.PromptMode,
			PromptPreview:   r.PromptPreview,
			PromptBody:      r.PromptBody,
			PromptTruncated: r.PromptTruncated,
			Tools:           r.Tools,
			ToolsDeclared:   r.ToolsDeclared,
			DisallowedTools: r.DisallowedTools,
			Skills:          r.Skills,
			Isolation:       r.Isolation,
		})
	}
	return out, nil
}

func (d *Driver) catalogAgentsManage(_ context.Context, _ protocol.HistorySource, raw json.RawMessage) (any, error) {
	var body struct {
		Action  string `json:"action"`
		Name    string `json:"name"`
		Enabled *bool  `json:"enabled"`
	}
	if len(raw) > 0 && json.Unmarshal(raw, &body) != nil {
		return nil, protocol.ErrInvalid
	}
	switch body.Action {
	case "setDefault":
		if err := d.SetConfigAgentName(strings.TrimSpace(body.Name)); err != nil {
			return nil, badRequest(err.Error())
		}
		return map[string]any{"ok": true}, nil
	case "toggle":
		if body.Enabled == nil {
			return nil, badRequest("需要 enabled")
		}
		if err := d.SetSubagentToggle(strings.TrimSpace(body.Name), *body.Enabled); err != nil {
			return nil, badRequest(err.Error())
		}
		return map[string]any{"ok": true}, nil
	default:
		return nil, protocol.ErrInvalid
	}
}

func (d *Driver) catalogWorkflowsList(ctx context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	raw, err := d.sessionCatalogCall(ctx, src, "x.ai/workflows/list", map[string]any{})
	if err != nil {
		return nil, err
	}
	list, err := nativeList(raw, "workflows")
	if err != nil {
		return nil, err
	}
	out := make([]capri.CatalogWorkflow, 0, len(list))
	for _, item := range list {
		w := stdio.Map(item)
		name := stdio.Text(w["name"])
		if name == "" {
			continue
		}
		wf := capri.CatalogWorkflow{
			Name:        name,
			Description: stdio.Text(w["description"]),
			WhenToUse:   stdio.Text(w["when_to_use"]),
			Source:      stdio.Text(w["source"]),
			Scope:       stdio.Text(w["scope"]),
			Path:        stdio.Text(w["path"]),
			RunID:       stdio.Text(w["runId"]),
			Status:      stdio.Text(w["status"]),
		}
		if wf.WhenToUse == "" {
			wf.WhenToUse = stdio.Text(w["whenToUse"])
		}
		if members := stdio.List(w["members"]); len(members) > 0 {
			wf.Members = make([]capri.CatalogWorkflowMember, 0, len(members))
			for _, m := range members {
				mm := stdio.Map(m)
				if label := stdio.Text(mm["label"]); label != "" {
					wf.Members = append(wf.Members, capri.CatalogWorkflowMember{
						Label:   label,
						Phase:   stdio.Text(mm["phase"]),
						Outcome: stdio.Text(mm["outcome"]),
					})
				}
			}
		}
		out = append(out, wf)
	}
	return out, nil
}

func (d *Driver) catalogChanges(ctx context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	unloaded, err := d.CheckUnloadedSession(src.NativeID, src.Cwd)
	if err != nil {
		return nil, err
	}
	if unloaded {
		return capri.CatalogChangesPayload{Files: []capri.CatalogDiffFile{}}, nil
	}
	reply, err := d.sessionCatalogCall(ctx, src, "x.ai/hunk-tracker/get-hunks", map[string]any{"source": "agent"})
	if err != nil {
		return nil, err
	}
	data, err := nativeObject(reply)
	if err != nil {
		return nil, err
	}
	var order []string
	byPath := map[string]*capri.CatalogDiffFile{}
	for _, rawHunk := range stdio.List(data["hunks"]) {
		hunk := stdio.Map(rawHunk)
		if stdio.Text(stdio.Map(hunk["source"])["type"]) != "agent" {
			continue
		}
		path := stdio.Text(hunk["path"])
		patch := stdio.Text(hunk["patch"])
		if path == "" || patch == "" {
			continue
		}
		entry, ok := byPath[path]
		if !ok {
			entry = &capri.CatalogDiffFile{Path: path}
			byPath[path] = entry
			order = append(order, path)
		}
		if entry.Patch != "" {
			entry.Patch += "\n"
		}
		entry.Patch += patch
		for _, line := range strings.Split(patch, "\n") {
			if strings.HasPrefix(line, "+") && !strings.HasPrefix(line, "+++") {
				entry.Additions++
			} else if strings.HasPrefix(line, "-") && !strings.HasPrefix(line, "---") {
				entry.Deletions++
			}
		}
	}
	files := make([]capri.CatalogDiffFile, 0, len(order))
	for _, path := range order {
		files = append(files, *byPath[path])
	}
	return capri.CatalogChangesPayload{Files: files}, nil
}
