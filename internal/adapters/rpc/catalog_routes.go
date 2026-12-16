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
		driver.mu.RLock()
		connection := driver.peers[source.NativeID]
		driver.mu.RUnlock()
		if connection == nil || connection.id == "" || connection.id != source.NativeID || connection.publicID != source.ID || source.Cwd != connection.cwd {
			return nil, protocol.ErrNotFound
		}
		var body object
		if len(raw) > 0 && json.Unmarshal(raw, &body) != nil {
			return nil, protocol.ErrInvalid
		}
		ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
		defer cancel()
		result, err := handler(connection, ctx, body)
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
