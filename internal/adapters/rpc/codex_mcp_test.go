package rpc

import (
	"strings"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func TestCodexMcpNotificationsAreScopedToAnAttemptOrThread(t *testing.T) {
	client := new(stdio.Client)
	d := &Driver{Kind: "codex", peers: map[string]*peer{}}
	events := map[string][]protocol.Event{}
	for _, id := range []string{"a", "b"} {
		d.peers[id] = &peer{client: client, id: id, driver: d, sink: protocol.Sink{Emit: func(event protocol.Event) {
			events[id] = append(events[id], event)
		}}}
	}
	owner := d.peers["a"]
	owner.logins.Store("active", codexLogin{name: "demo", until: time.Now().Add(time.Minute)})
	owner.logins.Store("expired", codexLogin{name: "demo", until: time.Now().Add(-time.Minute)})
	if !owner.KeepAlive() || d.peers["b"].KeepAlive() {
		t.Fatal("waiting for authorization should keep only its own peer alive")
	}
	if _, ok := owner.logins.Load("expired"); ok {
		t.Fatal("expired login retained")
	}
	completed := func(c *stdio.Client, name, loginID string) {
		d.receive(c, object{"method": "mcpServer/oauthLogin/completed", "params": object{
			"loginId": loginID, "name": name, "success": false, "error": "denied: Bearer hidden",
		}})
	}
	completed(new(stdio.Client), "demo", "active")
	completed(client, "other", "active")
	completed(client, "demo", "expired")
	if len(events) != 0 || !owner.KeepAlive() {
		t.Fatal("a foreign callback consumed the active attempt", events)
	}
	completed(client, "demo", "active")
	completed(client, "demo", "active")
	if got := events["a"]; len(got) != 2 || got[0].Type != protocol.MCPServersUpdated || got[1].Type != protocol.Notice ||
		!strings.Contains(got[1].Text, "denied") || strings.Contains(got[1].Text, "hidden") || owner.KeepAlive() || len(events["b"]) > 0 {
		t.Fatal(events)
	}
	d.receive(client, object{"method": "mcpServer/oauthLogin/completed", "params": object{"threadId": "b", "name": "demo", "success": true}})
	d.receive(client, object{"method": "mcpServer/startupStatus/updated", "params": object{
		"threadId": "b", "name": "demo", "status": "failed", "error": "https://example.invalid/?code=hidden",
	}})
	if got := events["b"]; len(got) != 3 || got[0].Type != protocol.MCPServersUpdated || got[2].Type != protocol.MCPServerStatus ||
		got[2].MCP == nil || got[2].MCP.Name != "demo" || got[2].MCP.Status != "failed" || strings.Contains(got[2].MCP.Detail, "hidden") || len(events["a"]) != 2 {
		t.Fatal(events)
	}
}
