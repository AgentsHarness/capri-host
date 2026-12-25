package opencode

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (d *Driver) SessionExtensions() []protocol.Extension {
	return []protocol.Extension{
		{Name: "mcp/list", Capability: capri.CatalogMcp, Timeout: 20 * time.Second, Run: d.mcpList},
		{Name: "mcp/manage", Capability: capri.CatalogMcpManage, Idle: true, Timeout: 20 * time.Second, Run: d.mcpManage},
		{Name: "plugins/list", Capability: capri.CatalogPlugins, Timeout: 20 * time.Second, Run: d.pluginsList},
		{Name: "plugins/manage", Capability: capri.CatalogPluginsManage, Timeout: 60 * time.Second, Run: d.pluginsManage},
		{Name: "skills/list", Capability: capri.CatalogSkills, Timeout: 20 * time.Second, Run: d.skillsList},
		{Name: "agents/list", Capability: capri.CatalogAgents, Timeout: 20 * time.Second, Run: d.agentsList},
		{Name: "changes", Capability: capri.CatalogChanges, Timeout: 20 * time.Second, Run: d.sessionChanges},
		{Name: "permissions/list", Capability: capri.CatalogPermissions, Timeout: 15 * time.Second, Run: d.permissionsList},
		{Name: "permissions/manage", Capability: capri.CatalogPermissionsManage, Timeout: 15 * time.Second, Run: d.permissionsManage},
		{Name: "inbox/list", Capability: capri.CatalogInbox, Timeout: 15 * time.Second, Run: d.inboxList},
		{Name: "inbox/manage", Capability: capri.CatalogInboxManage, Timeout: 15 * time.Second, Run: d.inboxManage},
	}
}

func mapMCPStatus(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "connected":
		return "connected"
	case "pending":
		return "starting"
	case "disabled":
		return "disabled"
	case "needs_auth":
		return "needs_auth"
	case "failed":
		return "error"
	default:
		return raw
	}
}

func (d *Driver) mcpList(ctx context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	var servers []ocMcpServer
	if err := d.getData(ctx, false, withLocation("/api/mcp", src.Cwd), &servers); err != nil {
		return nil, mapAPIError(err)
	}
	resourcesByServer := make(map[string][]object)
	templatesByServer := make(map[string][]object)
	var rawCat json.RawMessage
	if err := d.getData(ctx, false, withLocation("/api/mcp/resource", src.Cwd), &rawCat); err == nil && len(rawCat) > 0 {
		var cat struct {
			Resources []ocMcpResource `json:"resources"`
			Templates []ocMcpResource `json:"templates"`
		}
		if json.Unmarshal(rawCat, &cat) == nil {
			for _, r := range cat.Resources {
				if r.URI != "" {
					resourcesByServer[r.Server] = append(resourcesByServer[r.Server], object{
						"name": cmp.Or(r.Name, r.URI), "uri": r.URI, "description": r.Description,
					})
				}
			}
			for _, t := range cat.Templates {
				if t.URITemplate != "" {
					templatesByServer[t.Server] = append(templatesByServer[t.Server], object{
						"name": cmp.Or(t.Name, t.URITemplate), "uriTemplate": t.URITemplate, "description": t.Description,
					})
				}
			}
		}
	}
	rows := make([]object, 0, len(servers))
	for _, s := range servers {
		if strings.TrimSpace(s.Name) == "" {
			continue
		}
		row := object{
			"name":   s.Name,
			"source": cmp.Or(s.Title, "opencode"),
			"status": mapMCPStatus(s.Status.Status),
			"tools":  []object{},
		}
		if res := resourcesByServer[s.Name]; len(res) > 0 {
			row["resources"] = res
		}
		if tmpl := templatesByServer[s.Name]; len(tmpl) > 0 {
			row["resourceTemplates"] = tmpl
		}
		if s.Status.Error != "" {
			row["toolsError"] = s.Status.Error
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func (d *Driver) mcpManage(ctx context.Context, src protocol.HistorySource, raw json.RawMessage) (any, error) {
	var body object
	if len(raw) == 0 || json.Unmarshal(raw, &body) != nil {
		return nil, protocol.ErrInvalid
	}
	name := strings.TrimSpace(firstString(body, "name"))
	if name == "" || strings.ContainsAny(name, "/\\\r\n") {
		return nil, protocol.ErrInvalid
	}
	action, _ := body["action"].(string)
	switch action {
	case "toggle":
		enabled, ok := body["enabled"].(bool)
		if !ok {
			return nil, protocol.ErrInvalid
		}
		verb := "disconnect"
		if enabled {
			verb = "connect"
		}
		path := withLocation("/api/experimental/mcp/"+url.PathEscape(name)+"/"+verb, src.Cwd)
		if err := d.doJSON(ctx, true, http.MethodPost, path, object{}, nil); err != nil {
			return nil, mapAPIError(err)
		}
		return object{"name": name, "enabled": enabled, "ok": true}, nil

	case "remove":
		path := withLocation("/api/experimental/mcp/"+url.PathEscape(name), src.Cwd)
		if err := d.doJSON(ctx, true, http.MethodDelete, path, nil, nil); err != nil {
			return nil, mapAPIError(err)
		}
		return object{"name": name, "ok": true}, nil

	case "add":
		cmd := strings.TrimSpace(firstString(body, "command"))
		addr := strings.TrimSpace(firstString(body, "url"))
		if (cmd == "") == (addr == "") {
			return nil, protocol.ErrInvalid
		}
		var cfg object
		if cmd != "" {
			cmdline := []string{cmd}
			if args, ok := body["args"].([]any); ok {
				for _, a := range args {
					if s, ok := a.(string); ok {
						cmdline = append(cmdline, s)
					}
				}
			}
			cfg = object{"type": "local", "command": cmdline}
			if env, ok := body["env"].(map[string]any); ok && len(env) > 0 {
				cfg["environment"] = env
			}
		} else {
			cfg = object{"type": "remote", "url": addr}
			if hdrs, ok := body["headers"].(map[string]any); ok && len(hdrs) > 0 {
				cfg["headers"] = hdrs
			}
		}
		path := withLocation("/api/experimental/mcp/"+url.PathEscape(name), src.Cwd)
		if err := d.doJSON(ctx, true, http.MethodPut, path, object{"config": cfg}, nil); err != nil {
			return nil, mapAPIError(err)
		}
		return object{"name": name, "ok": true}, nil

	default:
		return nil, protocol.ErrInvalid
	}
}

func normalizePlugins(list []ocPluginInfo) []object {
	rows := make([]object, 0, len(list))
	for _, p := range list {
		if strings.TrimSpace(p.ID) == "" {
			continue
		}
		row := object{
			"name":      p.ID,
			"source":    cmp.Or(p.Source.Type, "local"),
			"enabled":   p.State.Status == "active",
			"canToggle": false,
			"status":    p.State.Status,
			"version":   cmp.Or(p.Source.Version, p.Version),
		}
		if p.Source.Outdated {
			row["outdated"] = true
		}
		if p.Source.Type == "package" && p.Source.Target != "" {
			row["updateTarget"] = p.Source.Target
		}
		if desc := cmp.Or(p.State.Error, p.Source.Path); desc != "" {
			row["description"] = desc
		}
		rows = append(rows, row)
	}
	return rows
}

func (d *Driver) pluginsList(ctx context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	var list []ocPluginInfo
	if err := d.getData(ctx, false, withLocation("/api/plugin", src.Cwd), &list); err != nil {
		return nil, mapAPIError(err)
	}
	return normalizePlugins(list), nil
}

func (d *Driver) pluginsManage(ctx context.Context, src protocol.HistorySource, raw json.RawMessage) (any, error) {
	var body object
	if len(raw) == 0 || json.Unmarshal(raw, &body) != nil {
		return nil, protocol.ErrInvalid
	}
	action, _ := body["action"].(string)
	switch action {
	case "check":
		var rawList json.RawMessage
		if err := d.doJSON(ctx, true, http.MethodPost, withLocation("/api/plugin/check", src.Cwd), object{}, &rawList); err != nil {
			return nil, mapAPIError(err)
		}
		// Both array and {data: [...]} responses represent the same POST.
		if len(rawList) > 0 && rawList[0] == '{' {
			var env struct{ Data json.RawMessage }
			if err := json.Unmarshal(rawList, &env); err != nil {
				return nil, err
			}
			rawList = env.Data
		}
		var list []ocPluginInfo
		if err := json.Unmarshal(rawList, &list); err != nil {
			return nil, err
		}
		return normalizePlugins(list), nil

	case "update":
		var targets []string
		if rawList, ok := body["targets"].([]any); ok {
			for _, item := range rawList {
				if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
					targets = append(targets, strings.TrimSpace(s))
				}
			}
		}
		if len(targets) == 0 {
			if single := strings.TrimSpace(firstString(body, "target", "name")); single != "" {
				targets = append(targets, single)
			}
		}
		if len(targets) == 0 {
			return nil, protocol.ErrInvalid
		}
		if err := d.doJSON(ctx, true, http.MethodPost, withLocation("/api/plugin/update", src.Cwd), object{"targets": targets}, nil); err != nil {
			return nil, mapAPIError(err)
		}
		return object{"ok": true, "updated": targets}, nil

	default:
		return nil, protocol.ErrInvalid
	}
}

func (d *Driver) skillsList(ctx context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	var list []ocSkillInfo
	if err := d.getData(ctx, false, withLocation("/api/skill", src.Cwd), &list); err != nil {
		return nil, mapAPIError(err)
	}
	const maxSkillContentBytes = 32 << 10
	rows := make([]object, 0, len(list))
	for _, s := range list {
		name := cmp.Or(strings.TrimSpace(s.Name), strings.TrimSpace(s.ID))
		if name == "" {
			continue
		}
		row := object{
			"name":        name,
			"id":          cmp.Or(s.ID, name),
			"description": s.Description,
			"source":      "skill",
			"scope":       skillScope(s.Path, src.Cwd),
			"enabled":     true,
		}
		if s.Content != "" {
			content := s.Content
			if len(content) > maxSkillContentBytes {
				content = content[:maxSkillContentBytes]
			}
			row["content"] = content
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func extractAgentPrompt(a ocAgentInfo) (body, mode string, truncated bool) {
	if strings.TrimSpace(a.System) != "" {
		body = a.System
		mode = "system"
	} else if len(a.Instructions) > 0 {
		var plain string
		if json.Unmarshal(a.Instructions, &plain) == nil && strings.TrimSpace(plain) != "" {
			body = plain
			mode = "instructions"
		} else {
			var pair struct {
				Selected   string `json:"selected"`
				Unselected string `json:"unselected"`
			}
			if json.Unmarshal(a.Instructions, &pair) == nil {
				if strings.TrimSpace(pair.Selected) != "" {
					body = pair.Selected
					mode = "instructions"
				} else if strings.TrimSpace(pair.Unselected) != "" {
					body = pair.Unselected
					mode = "instructions"
				}
			}
		}
	}
	const maxPromptBytes = 256 << 10
	if len(body) > maxPromptBytes {
		body = body[:maxPromptBytes]
		truncated = true
	}
	return body, mode, truncated
}

func (d *Driver) agentsList(ctx context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	var agents []ocAgentInfo
	if err := d.getData(ctx, false, withLocation("/api/agent", src.Cwd), &agents); err != nil {
		return nil, mapAPIError(err)
	}
	activeAgent := ""
	if src.NativeID != "" {
		var sess ocSessionInfo
		if err := d.getData(ctx, false, "/api/session/"+url.PathEscape(src.NativeID), &sess); err == nil {
			activeAgent = sess.Agent
		}
	}
	rows := make([]object, 0, len(agents))
	for _, a := range agents {
		if a.Hidden || strings.TrimSpace(a.ID) == "" {
			continue
		}
		row := object{
			"name":        a.ID,
			"scope":       cmp.Or(a.Mode, "primary"),
			"description": a.Description,
			"active":      a.ID == activeAgent,
			"isDefault":   a.ID == "build",
			"enabled":     !a.Disabled,
		}
		if a.Model != nil {
			if full := a.Model.fullID(); full != "" {
				row["model"] = full
			}
			if a.Model.Variant != "" {
				row["effort"] = a.Model.Variant
			}
		}
		if body, mode, truncated := extractAgentPrompt(a); body != "" {
			row["promptBody"] = body
			row["promptMode"] = mode
			if truncated {
				row["promptTruncated"] = true
			}
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func (d *Driver) sessionChanges(ctx context.Context, src protocol.HistorySource, raw json.RawMessage) (any, error) {
	if src.NativeID == "" {
		return nil, protocol.ErrInvalid
	}
	var body struct {
		From    string `json:"from"`
		To      string `json:"to"`
		Context *int   `json:"context"`
	}
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &body)
	}
	if _, err := d.endpoint(ctx, false); err != nil {
		if errors.Is(err, errServerNotRunning) {
			return object{"files": []object{}}, nil
		}
		return nil, mapAPIError(err)
	}
	fromID := strings.TrimSpace(body.From)
	toID := strings.TrimSpace(body.To)
	if fromID == "" && toID == "" {
		msgs, err := d.loadMessagesAsc(ctx, src.NativeID)
		if err != nil {
			return nil, err
		}
		for _, m := range msgs {
			if m.Type != "user" || m.ID == "" {
				continue
			}
			if fromID == "" {
				fromID = m.ID
			} else {
				toID = m.ID
			}
		}
		if fromID == "" {
			return object{"files": []object{}}, nil
		}
	}
	q := url.Values{}
	if fromID != "" {
		q.Set("from", fromID)
	}
	if toID != "" && toID != fromID {
		q.Set("to", toID)
	}
	ctxLines := 3
	if body.Context != nil && *body.Context >= 0 {
		ctxLines = *body.Context
	}
	q.Set("context", strconv.Itoa(ctxLines))
	var diffs []ocFileDiff
	if err := d.getData(ctx, false, "/api/session/"+url.PathEscape(src.NativeID)+"/diff?"+q.Encode(), &diffs); err != nil {
		if errors.Is(err, errServerNotRunning) {
			return object{"files": []object{}}, nil
		}
		return nil, mapAPIError(err)
	}
	files := make([]object, 0, len(diffs))
	for _, diff := range diffs {
		path := diff.name()
		patch := cmp.Or(diff.Patch, diff.Diff)
		if path == "" || patch == "" {
			continue
		}
		row := object{
			"path":      path,
			"patch":     patch,
			"additions": diff.Additions,
			"deletions": diff.Deletions,
		}
		if diff.Status != "" {
			row["status"] = diff.Status
		}
		files = append(files, row)
	}
	return object{"files": files}, nil
}

func (d *Driver) permissionsList(ctx context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	if src.NativeID == "" {
		return nil, protocol.ErrInvalid
	}
	var (
		sessionRules []ocPermissionRule
		saved        []ocSavedPermission
		err          error
	)
	if _, epErr := d.endpoint(ctx, false); epErr == nil {
		var sess ocSessionInfo
		if err = d.getData(ctx, false, "/api/session/"+url.PathEscape(src.NativeID), &sess); err == nil {
			sessionRules = sess.Permissions
		}
		_ = d.getData(ctx, false, withLocation("/api/permission/saved", src.Cwd), &saved)
	} else {
		if sess, sqlErr := d.sessionByIDSQLite(ctx, src.NativeID); sqlErr == nil {
			sessionRules = sess.Permissions
		}
		saved, _ = d.savedPermissionsSQLite(ctx, src.NativeID)
	}
	if sessionRules == nil {
		sessionRules = []ocPermissionRule{}
	}
	savedRows := make([]object, 0, len(saved))
	for _, item := range saved {
		if item.ID == "" {
			continue
		}
		row := object{
			"id":       item.ID,
			"action":   item.Action,
			"resource": item.Resource,
		}
		if item.Time.Created > 0 {
			row["createdAt"] = item.Time.Created
		}
		if item.Time.Updated > 0 {
			row["updatedAt"] = item.Time.Updated
		}
		savedRows = append(savedRows, row)
	}
	return object{"sessionRules": sessionRules, "saved": savedRows}, nil
}

func (d *Driver) permissionsManage(ctx context.Context, src protocol.HistorySource, raw json.RawMessage) (any, error) {
	var body struct {
		Action     string `json:"action"`
		ID         string `json:"id"`
		RuleAction string `json:"ruleAction"`
		Resource   string `json:"resource"`
	}
	if len(raw) == 0 || json.Unmarshal(raw, &body) != nil {
		return nil, protocol.ErrInvalid
	}
	switch body.Action {
	case "remove":
		id := strings.TrimSpace(body.ID)
		if id == "" || strings.ContainsAny(id, "/\\\r\n") {
			return nil, protocol.ErrInvalid
		}
		if err := d.doJSON(ctx, true, http.MethodDelete, "/api/permission/saved/"+url.PathEscape(id), nil, nil); err != nil {
			return nil, mapAPIError(err)
		}
		return object{"ok": true, "id": id}, nil

	case "update":
		id := strings.TrimSpace(body.ID)
		if id == "" || strings.ContainsAny(id, "/\\\r\n") || (body.RuleAction == "" && body.Resource == "") {
			return nil, protocol.ErrInvalid
		}
		patch := object{}
		if body.RuleAction != "" {
			patch["action"] = body.RuleAction
		}
		if body.Resource != "" {
			patch["resource"] = body.Resource
		}
		var env struct {
			Data ocSavedPermission `json:"data"`
		}
		if err := d.doJSON(ctx, true, http.MethodPatch, "/api/permission/saved/"+url.PathEscape(id), patch, &env); err != nil {
			return nil, mapAPIError(err)
		}
		item := env.Data
		return object{
			"ok": true,
			"item": object{
				"id":        cmp.Or(item.ID, id),
				"action":    cmp.Or(item.Action, body.RuleAction),
				"resource":  cmp.Or(item.Resource, body.Resource),
				"createdAt": item.Time.Created,
				"updatedAt": item.Time.Updated,
			},
		}, nil

	case "clearSession":
		if src.NativeID == "" {
			return nil, protocol.ErrInvalid
		}
		if err := d.doJSON(ctx, true, http.MethodPatch, "/api/session/"+url.PathEscape(src.NativeID), object{"permissions": []ocPermissionRule{}}, nil); err != nil {
			return nil, mapAPIError(err)
		}
		if p := d.getPeer(src.NativeID); p != nil {
			p.mu.Lock()
			p.permission = permDefault
			p.customRules = nil
			agent := cmp.Or(p.agent, "build")
			p.mu.Unlock()
			p.emit(protocol.Event{
				Type:  protocol.Modes,
				Modes: &capri.RuntimeModes{Permission: permDefault, AgentPreset: agent},
			})
		}
		return object{"ok": true}, nil

	default:
		return nil, protocol.ErrInvalid
	}
}

func (d *Driver) inboxList(ctx context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	if src.NativeID == "" {
		return []protocol.InboxItem{}, nil
	}
	p := d.getPeer(src.NativeID)
	var version uint64
	if p != nil {
		version = p.inboxVersion()
	}
	var items []ocInboxItem
	if err := d.getData(ctx, false, "/api/session/"+url.PathEscape(src.NativeID)+"/inbox", &items); err != nil {
		if errors.Is(err, errServerNotRunning) {
			return []protocol.InboxItem{}, nil
		}
		var ae *apiError
		if errors.As(err, &ae) && ae.Status == http.StatusNotFound {
			return []protocol.InboxItem{}, nil
		}
		return nil, mapAPIError(err)
	}
	if p != nil {
		return p.replaceInbox(version, items), nil
	}
	out := make([]protocol.InboxItem, 0, len(items))
	for _, item := range items {
		out = append(out, item.toProtocol(""))
	}
	return out, nil
}

func (d *Driver) inboxManage(ctx context.Context, src protocol.HistorySource, raw json.RawMessage) (any, error) {
	var body object
	if len(raw) == 0 || json.Unmarshal(raw, &body) != nil {
		return nil, protocol.ErrInvalid
	}
	if src.NativeID == "" {
		return nil, protocol.ErrInvalid
	}
	id := strings.TrimSpace(firstString(body, "id"))
	if id == "" || strings.ContainsAny(id, "/\\\r\n") {
		return nil, protocol.ErrInvalid
	}
	action, _ := body["action"].(string)
	switch action {
	case "delivery":
		delivery := strings.TrimSpace(firstString(body, "delivery"))
		if delivery != "steer" && delivery != "queue" {
			return nil, protocol.ErrInvalid
		}
		if err := d.doJSON(ctx, true, http.MethodPatch, "/api/session/"+url.PathEscape(src.NativeID)+"/inbox/"+url.PathEscape(id), object{"delivery": delivery}, nil); err != nil {
			return nil, mapAPIError(err)
		}
		return object{"ok": true, "id": id, "delivery": delivery}, nil
	case "cancel":
		if err := d.doJSON(ctx, true, http.MethodDelete, "/api/session/"+url.PathEscape(src.NativeID)+"/inbox/"+url.PathEscape(id), nil, nil); err != nil {
			return nil, mapAPIError(err)
		}
		return object{"ok": true, "id": id}, nil
	default:
		return nil, protocol.ErrInvalid
	}
}
