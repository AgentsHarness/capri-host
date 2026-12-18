package rpc

import (
	"context"
	"maps"
	"os"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/response"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestCodexElicitationReplies(t *testing.T) {
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	driver := &Driver{Kind: "codex", Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=codex"}}
	content := object{"count": 2.0, "enabled": false, "color": "red", "tags": []any{"a", "b"}, "note": "🎧"}
	sink := protocol.Sink{Ask: func(req protocol.Interaction, reply func(protocol.Answer) error) {
		row := response.Pending("capri", "dialog", req, time.Now())
		if row.InteractionKind != "mcp_elicit" || row.Params["_meta"] != nil || row.Params["threadId"] != nil {
			t.Errorf("unexpected card: %#v", row)
		}
		result := object{"outcome": row.Params["message"]}
		if row.Params["mode"] == "form" && result["outcome"] == "accept" {
			invalid := object{"count": 1.2, "enabled": "false", "color": "blue", "note": "ab", "tags": []any{"a", "a"}, "other": "x"}
			for name, value := range invalid {
				bad := maps.Clone(content)
				bad[name] = value
				if _, err := response.Decode(req, capri.ClientResponse{Result: object{"outcome": "accept", "content": bad}}); err == nil {
					t.Errorf("accepted invalid %s", name)
				}
			}
			if _, err := response.Decode(req, capri.ClientResponse{Result: object{"outcome": "accept", "content": object{}}}); err == nil {
				t.Error("accepted incomplete form")
			}
			result["content"] = content
		}
		if row.Params["mode"] == "url" && row.Params["waitForCompletion"] != false {
			t.Error("Codex has no elicit_complete")
		}
		answer := protocol.Answer{Cancelled: true}
		if response.Valid(req) {
			decoded, err := response.Decode(req, capri.ClientResponse{Result: result})
			if err != nil {
				t.Error(err)
			}
			answer = decoded
		}
		if err := reply(answer); err != nil {
			t.Error(err)
		}
	}}
	p, opened, err := driver.Open(ctx, protocol.OpenOptions{ID: "capri", Cwd: t.TempDir()}, sink)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	schema := object{"type": "object", "required": []string{"count", "enabled"}, "properties": object{
		"count": object{"type": "integer", "minimum": 0, "maximum": 2}, "enabled": object{"type": "boolean"},
		"note": object{"type": "string", "maxLength": 1}, "color": object{"type": "string", "oneOf": []object{{"const": "red"}}},
		"tags": object{"type": "array", "items": object{"anyOf": []object{{"const": "a"}, {"const": "b"}}}, "maxItems": 2},
	}}
	var requests []object
	add := func(mode, outcome, address string, expected object) {
		id := len(requests) + 1
		params := object{"mode": mode, "threadId": opened.NativeID, "serverName": "test", "_meta": object{"private": true}, "message": outcome, "requestedSchema": schema, "url": address}
		requests = append(requests, object{
			"frame": object{"id": id, "method": "mcpServer/elicitation/request", "params": params},
			"want":  object{"id": id, "jsonrpc": "2.0", "result": expected},
		})
	}
	add("form", "accept", "", object{"action": "accept", "content": content})
	add("openai/form", "decline", "", object{"action": "decline"})
	add("openaiForm", "cancel", "", object{"action": "cancel"})
	add("url", "accept", "https://example.test/allow", object{"action": "accept"})
	add("url", "accept", "https://user@example.test/", object{"action": "cancel"})
	add("openai/userVerification", "accept", "", object{"action": "decline"})
	if _, err := call(driver.client, ctx, "fixture/ask", object{"requests": requests}); err != nil {
		t.Fatal(err)
	}
}
