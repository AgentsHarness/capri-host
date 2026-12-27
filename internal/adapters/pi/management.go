package pi

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/timeline"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type managementRoute struct {
	path           string
	grant          string
	idle           bool
	workspaceWrite bool
}

var management = []managementRoute{
	{path: capri.PiSessionPath, grant: capri.PiSession},
	{path: capri.PiRetryAbortPath, grant: capri.PiSessionManage},
}

func (driver Driver) sessionChanges(ctx context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
	if src.File == "" {
		return object{"files": []timeline.SessionDiffFile{}}, nil
	}
	rows, err := driver.History(ctx, src)
	if err != nil {
		return nil, err
	}
	acc := timeline.NewSessionDiffAccumulator(src.Cwd)
	acc.CollectFromReplay(rows)
	return object{"files": acc.Files()}, nil
}

func (driver Driver) runPeerAction(idle bool, run func(context.Context, *peer, object) (any, error)) func(context.Context, protocol.Peer, json.RawMessage) (any, error) {
	return func(ctx context.Context, attached protocol.Peer, body json.RawMessage) (any, error) {
		p, ok := attached.(*peer)
		var input object
		if !ok || (len(body) > 0 && json.Unmarshal(body, &input) != nil) {
			return nil, protocol.ErrInvalid
		}
		if input == nil {
			input = object{}
		}
		delete(input, "sessionId")
		delete(input, "cwd")
		delete(input, "runtimeId")
		timeout := 25 * time.Second
		if idle {
			timeout = 115 * time.Second
		}
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return run(ctx, p, input)
	}
}

func (driver Driver) SessionExtensions() []protocol.Extension {
	actions := make([]protocol.Extension, 0, len(management)+7)
	for _, route := range management {
		name, ok := strings.CutPrefix(route.path, capri.ExtensionPrefix+"pi/")
		if !ok {
			panic("invalid Pi extension: " + route.path)
		}
		route := route
		actions = append(actions, protocol.Extension{
			Name: name, Capability: route.grant, Live: true, Idle: route.idle, WorkspaceWrite: route.workspaceWrite,
			RunPeer: driver.runPeerAction(route.idle, func(ctx context.Context, p *peer, input object) (any, error) {
				switch route.path {
				case capri.PiSessionPath:
					return p.readSession(ctx, input)
				case capri.PiRetryAbortPath:
					if input["action"] != "abort" {
						return nil, protocol.ErrInvalid
					}
					_, err := p.Call(ctx, object{"type": "abort_retry"})
					return object{"stopped": err == nil}, err
				default:
					return nil, protocol.ErrUnsupported
				}
			}),
		})
	}
	actions = append(actions,
		protocol.Extension{
			Name: "mcp/list", Capability: capri.CatalogMcp, Live: true,
			RunPeer: driver.runPeerAction(false, func(ctx context.Context, p *peer, input object) (any, error) {
				status, err := p.mcpStatus(ctx)
				if err != nil {
					return nil, err
				}
				input["nativeStatus"] = status
				return p.invoke(ctx, "mcp/list", input)
			}),
		},
		protocol.Extension{
			Name: "mcp/manage", Capability: capri.CatalogMcpManage, Live: true, Idle: true, WorkspaceWrite: true,
			RunPeer: driver.runPeerAction(true, func(ctx context.Context, p *peer, input object) (any, error) {
				value, err := p.invoke(ctx, "mcp/manage", input)
				return stdio.RedactConfig(value), err
			}),
		},
		protocol.Extension{
			Name: "plugins/list", Capability: capri.CatalogPlugins, Live: true,
			RunPeer: driver.runPeerAction(false, func(ctx context.Context, p *peer, input object) (any, error) {
				value, err := p.invoke(ctx, "plugins/list", input)
				return stdio.RedactConfig(value), err
			}),
		},
		protocol.Extension{
			Name: "plugins/manage", Capability: capri.CatalogPluginsManage, Live: true, Idle: true, WorkspaceWrite: true,
			RunPeer: driver.runPeerAction(true, func(ctx context.Context, p *peer, input object) (any, error) {
				if input["action"] != "toggle" {
					return nil, protocol.ErrInvalid
				}
				req := object{
					"action":  "toggle",
					"kind":    "extensions",
					"path":    input["id"],
					"name":    input["name"],
					"enabled": input["enabled"],
					"reload":  true,
				}
				value, err := p.invoke(ctx, "packages/manage", req)
				return stdio.RedactConfig(value), err
			}),
		},
		protocol.Extension{
			Name: "skills/list", Capability: capri.CatalogSkills, Live: true,
			RunPeer: driver.runPeerAction(false, func(ctx context.Context, p *peer, input object) (any, error) {
				value, err := p.invoke(ctx, "skills/list", input)
				return stdio.RedactConfig(value), err
			}),
		},
		protocol.Extension{
			Name: "skills/manage", Capability: capri.CatalogSkillsManage, Live: true, Idle: true, WorkspaceWrite: true,
			RunPeer: driver.runPeerAction(true, func(ctx context.Context, p *peer, input object) (any, error) {
				req := object{
					"action":  "toggle",
					"kind":    "skills",
					"path":    input["id"],
					"name":    input["name"],
					"enabled": input["enabled"],
					"reload":  true,
				}
				value, err := p.invoke(ctx, "packages/manage", req)
				return stdio.RedactConfig(value), err
			}),
		},
		protocol.Extension{
			Name:       "changes",
			Capability: capri.CatalogChanges,
			Timeout:    20 * time.Second,
			Run:        driver.sessionChanges,
		},
	)
	return actions
}

// Pi exposes live connection state through its built-in /mcp command in
// RPC mode. Never dispatch to a project command that shadows it. The report
// is used only for display. Tool identity comes from the live SDK registry.
func (p *peer) mcpStatus(ctx context.Context) (object, error) {
	data, err := p.Call(ctx, object{"type": "get_commands"})
	if err != nil {
		return nil, err
	}
	for _, item := range stdio.List(data["commands"]) {
		row := stdio.Map(item)
		if row["name"] != "mcp" || stdio.Map(row["sourceInfo"])["path"] != "builtin:mcp" {
			continue
		}
		ctrl := &p.control
		ctrl.mu.Lock()
		status := object{}
		ctrl.mcp = &status
		ctrl.mu.Unlock()
		response, err := p.Call(ctx, object{"type": "prompt", "message": "/mcp"})
		ctrl.mu.Lock()
		ctrl.mcp = nil
		ctrl.mu.Unlock()
		if err != nil {
			return nil, err
		}
		if response["disposition"] != "handled" {
			return nil, protocol.ErrConflict
		}
		return status, nil
	}
	return object{}, nil
}

func (p *peer) sessionState(ctx context.Context, changed bool) (object, error) {
	result, err := p.Call(ctx, object{"type": "get_state"})
	if err != nil {
		return nil, err
	}
	if result["sessionId"] != p.nativeID {
		return nil, protocol.ErrConflict
	}
	p.batchMode.Store(result["followUpMode"] == "all")
	model := stdio.Map(result["model"])
	id := modelID(model)
	effort := stdio.Text(result["thinkingLevel"])
	if model["reasoning"] == false {
		effort = ""
	}
	if changed && id != "" {
		p.sink.Emit(protocol.Event{Type: protocol.Model, Model: id, API: stdio.Text(model["api"]), Effort: &effort, Context: &capri.ContextUsage{Size: count(model["contextWindow"])}})
	}
	result["retrying"] = p.retrying.Load()
	result["model"] = id
	result["thinkingLevel"] = effort
	return result, nil
}

func (p *peer) readSession(ctx context.Context, input object) (any, error) {
	var (
		res any
		err error
	)
	switch input["action"] {
	case "state":
		res, err = p.sessionState(ctx, false)
	case "ui":
		return p.display.snapshot(), nil
	case "last":
		res, err = p.Call(ctx, object{"type": "get_last_assistant_text"})
	case "entries", "messages":
		offset, limit := pageValue(input, "offset", 0), pageValue(input, "limit", 40)
		if offset < 0 || limit < 1 || limit > 100 {
			return nil, protocol.ErrInvalid
		}
		key := stdio.Text(input["action"])
		request := object{"type": "get_" + key}
		if after := stdio.Text(input["since"]); key == "entries" && after != "" {
			request["since"] = after
		}
		result, callErr := p.Call(ctx, request)
		if callErr != nil {
			err = callErr
			break
		}
		rows := stdio.List(result[key])
		if rows == nil {
			return nil, protocol.ErrConflict
		}
		end := len(rows)
		start := min(offset, end)
		result[key] = rows[start:min(start+limit, end)]
		result["total"] = end
		return result, nil
	default:
		return nil, protocol.ErrInvalid
	}
	if err != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return res, err
}

func pageValue(input object, key string, fallback int) int {
	value, present := input[key]
	if !present {
		return fallback
	}
	n, ok := value.(float64)
	if !ok || n != float64(int(n)) {
		return -1
	}
	return int(n)
}
