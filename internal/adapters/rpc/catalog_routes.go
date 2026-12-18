package rpc

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type catalogHandler func(*peer, context.Context, object) (any, error)

// A live extension is always bound to the native session selected by the Host.
// The client cannot specify an app-server thread ID or an ACP method.
func (driver *Driver) catalogAction(name, grant string, idle bool, handler catalogHandler) protocol.Extension {
	return protocol.Extension{Name: name, Capability: grant, Live: true, Idle: idle, Run: func(ctx context.Context, source protocol.HistorySource, raw json.RawMessage) (any, error) {
		connection, err := driver.attachedPeer(source)
		if err != nil {
			return nil, err
		}
		var body object
		if len(raw) > 0 && json.Unmarshal(raw, &body) != nil {
			return nil, protocol.ErrInvalid
		}
		timeout := 25 * time.Second
		if idle {
			timeout = 115 * time.Second
		}
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		result, err := handler(connection, ctx, body)
		if rejection, ok := err.(*stdio.Rejection); ok {
			err = &stdio.Rejection{Code: rejection.Code, Message: stdio.RedactText(rejection.Message)}
		}
		driver.mu.RLock()
		defer driver.mu.RUnlock()
		if driver.peers[source.NativeID] != connection {
			return nil, protocol.ErrConflict
		}
		return result, err
	}}
}

func (driver *Driver) codexCatalogExtensions() []protocol.Extension {
	return []protocol.Extension{
		driver.catalogAction("skills/list", capri.CodexSkills, false, func(p *peer, ctx context.Context, _ object) (any, error) { return p.codexSkillCommands(ctx) }),
		driver.catalogAction("skills/toggle", capri.CodexSkillsManage, true, (*peer).toggleCodexSkill),
		driver.catalogAction("mcp/list", capri.CodexMcp, false, (*peer).codexMcpList),
		driver.catalogAction("mcp/read-resource", capri.CodexMcp, false, (*peer).codexMcpRead),
		driver.catalogAction("mcp/call", capri.CodexMcpCall, true, (*peer).codexMcpCall),
		driver.catalogAction("plugins/list", capri.CodexPlugins, false, (*peer).codexPlugins),
		driver.catalogAction("hooks/list", capri.CodexHooks, false, (*peer).codexHooks),
	}
}

func harnessCatalog(action string) catalogHandler {
	return func(p *peer, ctx context.Context, body object) (any, error) {
		params := object{"sessionId": p.id}
		if action == "read" {
			server, uri := strings.TrimSpace(stdio.Text(body["server"])), strings.TrimSpace(stdio.Text(body["uri"]))
			if server == "" || uri == "" {
				return nil, protocol.ErrInvalid
			}
			params["server"], params["uri"] = server, uri
		}
		if action == "call" {
			server, tool := strings.TrimSpace(stdio.Text(body["server"])), strings.TrimSpace(stdio.Text(body["tool"]))
			args, ok := body["args"].(object)
			if server == "" || tool == "" || !ok && body["args"] != nil {
				return nil, protocol.ErrInvalid
			}
			params["server"], params["tool"], params["args"] = server, tool, args
		}
		result, err := call(p.client, ctx, "_capri/catalog/"+action, params)
		if err != nil {
			return nil, err
		}
		if result["sessionId"] != p.id || result["items"] == nil {
			return nil, protocol.ErrConflict
		}
		return result["items"], nil
	}
}
