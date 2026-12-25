package opencode

import (
	"cmp"
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (d *Driver) SessionExtensions() []protocol.Extension {
	return []protocol.Extension{
		{Name: "mcp/list", Capability: capri.OpenCodeMcp, Timeout: 20 * time.Second, Run: d.mcpList},
		{Name: "mcp/manage", Capability: capri.OpenCodeMcpManage, Idle: true, Timeout: 20 * time.Second, Run: d.mcpManage},
		{Name: "plugins/list", Capability: capri.OpenCodePlugins, Timeout: 20 * time.Second, Run: d.pluginsList},
		{Name: "skills/list", Capability: capri.OpenCodeSkills, Timeout: 20 * time.Second, Run: d.skillsList},
		{Name: "agents/list", Capability: capri.OpenCodeAgents, Timeout: 20 * time.Second, Run: d.agentsList},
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

func (d *Driver) pluginsList(ctx context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	var list []ocPluginInfo
	if err := d.getData(ctx, false, withLocation("/api/plugin", src.Cwd), &list); err != nil {
		return nil, mapAPIError(err)
	}
	rows := make([]object, 0, len(list))
	for _, p := range list {
		if strings.TrimSpace(p.ID) == "" {
			continue
		}
		rows = append(rows, object{
			"name":    p.ID,
			"source":  cmp.Or(p.Source.Type, "local"),
			"enabled": p.State.Status == "active",
			"status":  p.State.Status,
			"version": p.Version,
		})
	}
	return rows, nil
}

func (d *Driver) skillsList(ctx context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	var list []ocSkillInfo
	if err := d.getData(ctx, false, withLocation("/api/skill", src.Cwd), &list); err != nil {
		return nil, mapAPIError(err)
	}
	rows := make([]object, 0, len(list))
	for _, s := range list {
		name := cmp.Or(strings.TrimSpace(s.Name), strings.TrimSpace(s.ID))
		if name == "" {
			continue
		}
		rows = append(rows, object{
			"name":        name,
			"id":          cmp.Or(s.ID, name),
			"description": s.Description,
			"source":      "skill",
			"scope":       skillScope(s.Path, src.Cwd),
			"enabled":     true,
		})
	}
	return rows, nil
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
		rows = append(rows, object{
			"name":        a.ID,
			"scope":       cmp.Or(a.Mode, "primary"),
			"description": a.Description,
			"active":      a.ID == activeAgent,
			"isDefault":   a.ID == "build",
			"enabled":     true,
		})
	}
	return rows, nil
}
