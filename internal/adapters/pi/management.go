package pi

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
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
	{path: capri.PiSessionManagePath, grant: capri.PiSessionManage, idle: true},
	{path: capri.PiSessionImportPath, grant: capri.PiSessionManage, idle: true, workspaceWrite: true},
	{path: capri.PiRetryAbortPath, grant: capri.PiSessionManage},
	{path: capri.PiSettingsPath, grant: capri.PiSettings},
	{path: capri.PiSettingsManagePath, grant: capri.PiSettingsManage, idle: true, workspaceWrite: true},
	{path: capri.PiPackagesPath, grant: capri.PiPackages},
	{path: capri.PiPackagesManagePath, grant: capri.PiPackagesManage, idle: true, workspaceWrite: true},
	{path: capri.PiToolsPath, grant: capri.PiTools},
	{path: capri.PiToolsManagePath, grant: capri.PiToolsManage, idle: true, workspaceWrite: true},
	{path: capri.PiSkillsPath, grant: capri.PiSkills},
	{path: capri.PiPluginsPath, grant: capri.PiPlugins},
	{path: capri.PiMcpPath, grant: capri.PiMcp},
	{path: capri.PiMcpReadPath, grant: capri.PiMcp},
	{path: capri.PiMcpManagePath, grant: capri.PiMcpManage, idle: true, workspaceWrite: true},
	{path: capri.PiMcpAuthPath, grant: capri.PiMcpAuth, idle: true},
	{path: capri.PiMcpCallPath, grant: capri.PiMcpCall, idle: true, workspaceWrite: true},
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

func (driver Driver) SessionExtensions() []protocol.Extension {
	actions := make([]protocol.Extension, 0, len(management)+1)
	for _, route := range management {
		name, ok := strings.CutPrefix(route.path, capri.ExtensionPrefix+"pi/")
		if !ok {
			panic("invalid Pi extension: " + route.path)
		}
		actions = append(actions, protocol.Extension{Name: name, Capability: route.grant, Live: true, Idle: route.idle, WorkspaceWrite: route.workspaceWrite,
			RunPeer: func(ctx context.Context, attached protocol.Peer, body json.RawMessage) (any, error) {
				p, ok := attached.(*peer)
				var input object
				if !ok || json.Unmarshal(body, &input) != nil || input == nil {
					return nil, protocol.ErrInvalid
				}
				delete(input, "sessionId")
				delete(input, "cwd")
				delete(input, "runtimeId")
				timeout := 25 * time.Second
				if route.idle {
					timeout = 115 * time.Second
				}
				ctx, cancel := context.WithTimeout(ctx, timeout)
				defer cancel()
				switch route.path {
				case capri.PiSessionPath:
					return p.readSession(ctx, input)
				case capri.PiSessionManagePath:
					return p.changeSession(ctx, input)
				case capri.PiSessionImportPath:
					if input["action"] != "import" {
						return nil, protocol.ErrInvalid
					}
					var random [16]byte
					rand.Read(random[:])
					id := "pi_" + hex.EncodeToString(random[:])
					value, err := p.invoke(ctx, name, object{"path": input["path"], "newId": id})
					if err != nil {
						return nil, err
					}
					imported := stdio.Map(value)
					if imported["id"] != id || !sameWorkspace(imported["cwd"], p.tools.cwd) {
						return nil, protocol.ErrConflict
					}
					return driver.Describe(protocol.HistorySource{NativeID: id, Cwd: p.tools.cwd, File: stdio.Text(imported["path"])})
				case capri.PiMcpPath, capri.PiMcpReadPath, capri.PiMcpCallPath:
					// Pi reconnects in the background after a hot reload. Its own
					// /mcp awaits that startup before a tool is looked up.
					status, err := p.mcpStatus(ctx)
					if err != nil {
						return nil, err
					}
					if route.path == capri.PiMcpPath {
						input["nativeStatus"] = status
					}
				case capri.PiRetryAbortPath:
					if input["action"] != "abort" {
						return nil, protocol.ErrInvalid
					}
					_, err := p.Call(ctx, object{"type": "abort_retry"})
					return object{"stopped": err == nil}, err
				}
				value, err := p.invoke(ctx, name, input)
				switch route.grant {
				case capri.PiSettings, capri.PiSettingsManage, capri.PiPackages, capri.PiPackagesManage, capri.PiPlugins, capri.PiSkills, capri.PiMcpManage:
					value = stdio.RedactConfig(value)
				}
				return value, err
			},
		})
	}
	actions = append(actions, protocol.Extension{
		Name:       "changes",
		Capability: capri.CatalogChanges,
		Timeout:    20 * time.Second,
		Run:        driver.sessionChanges,
	})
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
	switch input["action"] {
	case "state":
		return p.sessionState(ctx, false)
	case "ui":
		return p.display.snapshot(), nil
	case "last":
		return p.Call(ctx, object{"type": "get_last_assistant_text"})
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
		result, err := p.Call(ctx, request)
		if err != nil {
			return nil, err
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

func (p *peer) changeSession(ctx context.Context, input object) (any, error) {
	cmd := object{}
	var modelChange bool
	switch input["action"] {
	case "steering", "followup":
		if input["mode"] != "all" && input["mode"] != "one-at-a-time" {
			return nil, protocol.ErrInvalid
		}
		cmd["type"] = "set_steering_mode"
		if input["action"] == "followup" {
			cmd["type"] = "set_follow_up_mode"
		}
		cmd["mode"] = input["mode"]
	case "compaction", "retry":
		enabled, ok := input["enabled"].(bool)
		if !ok {
			return nil, protocol.ErrInvalid
		}
		cmd["type"] = "set_auto_" + stdio.Text(input["action"])
		cmd["enabled"] = enabled
	case "cycleModel":
		cmd["type"] = "cycle_model"
		modelChange = true
	case "cycleThinking":
		cmd["type"] = "cycle_thinking_level"
		modelChange = true
	case "html":
		return p.exportHTML(ctx)
	case "jsonl", "share", "report":
		return p.invoke(ctx, "session/manage", input)
	default:
		return nil, protocol.ErrInvalid
	}
	if _, err := p.Call(ctx, cmd); err != nil {
		return nil, err
	}
	state, err := p.sessionState(ctx, modelChange)
	if err == nil && input["action"] == "retry" {
		state["autoRetryEnabled"] = cmd["enabled"]
	}
	return state, err
}

func (p *peer) exportHTML(ctx context.Context) (any, error) {
	dir, err := os.MkdirTemp("", "capri-pi-export-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "session.html")
	result, err := p.Call(ctx, object{"type": "export_html", "outputPath": path})
	if err != nil {
		return nil, err
	}
	if stdio.Text(result["path"]) != path {
		return nil, protocol.ErrConflict
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > 12<<20 {
		return nil, errors.New("Pi 导出文件异常或超过 12 MiB")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return object{"media": []object{{"name": "session.html", "mime": "text/html", "base64": base64.StdEncoding.EncodeToString(data)}}}, nil
}
