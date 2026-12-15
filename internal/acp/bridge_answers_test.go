package acp

import (
	"errors"
	"reflect"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/grokapi"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestNativePermissionExactOptionAndScope(t *testing.T) {
	for _, id := range []string{"allow-once", "tool", "server"} {
		t.Run(id, func(t *testing.T) {
			b, w := metaReadyBridge(t)
			params := permissionParams(map[string]any{"optionId": "allow-once", "kind": "allow_once"}, map[string]any{"optionId": "enable-always-approve", "kind": "allow_once"}, map[string]any{"optionId": "allow-always-mcp", "kind": "allow_always", "meta": map[string]any{"tool_name": "srv__list", "server_prefix": "srv"}}, rejectOnceOption())
			rid := pushPermission(t, b, w, params, 7)
			b.forwardPermission(float64(7), "session/request_permission", params)
			row := b.Snapshot().PendingRequests[0]
			if !row.PermissionMeta || row.InteractionKind != "permission" || len(b.Snapshot().PendingRequests) != 1 {
				t.Fatal(row)
			}
			for _, bad := range []grokapi.PermissionResponse{
				{OptionID: "allow-once", SessionID: "other"}, {OptionID: "allow-once", ReceivedAt: 1}, {OptionID: "allow_once"}, {OptionID: "allow-once", Cancelled: true},
				{OptionID: "allow-once", Scope: &PermissionScope{CommandParts: []string{"ls"}}},
				{OptionID: "allow-always-mcp", Scope: &PermissionScope{Kind: "tool", ToolName: "other"}},
				{OptionID: "allow-always-mcp", Scope: &PermissionScope{Kind: "server", Server: "elsewhere"}},
			} {
				bad.RequestID = rid
				if err := b.RespondPermission(bad); err == nil {
					t.Fatal(bad)
				}
			}
			if err := b.RespondClientRequest(rid, map[string]any{"outcome": "cancelled"}, ""); !errors.Is(err, protocol.ErrInvalid) || w.last() != nil {
				t.Fatal("wrong endpoint")
			}
			valid := grokapi.PermissionResponse{SessionID: "s1", ReceivedAt: row.ReceivedAt, RequestID: rid, OptionID: "allow-once"}
			var meta any
			if id == "tool" {
				valid.OptionID = "allow-always-mcp"
				valid.Scope = &PermissionScope{Kind: id, ToolName: "srv__list"}
				meta = map[string]any{"kind": id, "tool_name": "srv__list"}
			}
			if id == "server" {
				valid.OptionID = "allow-always-mcp"
				valid.Scope = &PermissionScope{Kind: id, Server: "srv"}
				meta = map[string]any{"kind": id, "server": "srv"}
			}
			result := map[string]any{"outcome": "accepted", "optionId": valid.OptionID}
			if valid.Scope != nil {
				result["scope"] = valid.Scope
			}
			if err := b.RespondInteraction(capri.ClientResponse{SessionID: row.SessionID, ReceivedAt: row.ReceivedAt,
				RequestID: rid, InteractionKind: row.InteractionKind, Result: result}); err != nil {
				t.Fatal(err)
			}
			res := waitForWireResponse(t, b, w, 7)
			if res["outcome"].(map[string]any)["optionId"] != valid.OptionID || !reflect.DeepEqual(res["_meta"], meta) || b.RespondPermission(valid) == nil {
				t.Fatal(res)
			}
		})
	}
}

func TestNativeInterviewAndTerminal(t *testing.T) {
	b, w := metaReadyBridge(t)
	params := map[string]any{"sessionId": "s1", "questions": []any{
		map[string]any{"question": "Fruit?", "options": []any{map[string]any{"label": "Pear"}}},
		map[string]any{"question": "Cities?", "multiSelect": true, "options": []any{map[string]any{"label": "Tokyo"}, map[string]any{"label": "Shanghai"}}},
	}}
	b.forwardXaiRequest(float64(7), methodAskUserQuestion, params)
	row := b.Snapshot().PendingRequests[0]
	if row.InteractionKind != "questions" {
		t.Fatal(row)
	}
	for _, answers := range []map[string]any{
		{"Fruit?": []any{"Pear"}},
		{"Fruit?": []any{"Other"}, "Cities?": []any{"Tokyo"}},
		{"Fruit?": []any{"Pear"}, "Cities?": []any{"missing"}},
		{"Fruit?": []any{"Pear", "Other"}, "Cities?": []any{"Tokyo"}},
		{"Fruit?": []any{"Pear"}, "Cities?": []any{"Tokyo", "Tokyo"}},
	} {
		if !errors.Is(b.RespondClientRequest(row.RequestID, map[string]any{"outcome": "accepted", "answers": answers}, ""), protocol.ErrInvalid) {
			t.Fatal(answers)
		}
	}
	result := map[string]any{"outcome": "accepted", "answers": map[string]any{"Fruit?": []any{"Pear"}, "Cities?": []any{"Tokyo", "Shanghai", "Other"}}, "annotations": map[string]any{"Cities?": map[string]any{"notes": "  Berlin\n"}}}
	if err := b.RespondInteraction(capri.ClientResponse{RequestID: row.RequestID, SessionID: "s1", ReceivedAt: row.ReceivedAt, Result: result}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(waitForWireResponse(t, b, w, 7), result) {
		t.Fatal(w.last())
	}
	b.forwardXaiRequest(float64(8), methodAskUserQuestion, params)
	b.forwardXaiRequest(float64(9), methodAskUserQuestion, params)
	second := b.Snapshot().PendingRequests[0]
	if err := b.RespondClientRequest(second.RequestID, map[string]any{"outcome": "cancelled"}, ""); err != nil || !b.SessionStateOf("s1").AwaitingInput {
		t.Fatal(err)
	}
	b.noteTurnEnd("s1")
	if len(b.Snapshot().PendingRequests) != 0 || b.SessionStateOf("s1").AwaitingInput {
		t.Fatal("pending survived terminal")
	}
}

func TestTypedPermissionProtocolError(t *testing.T) {
	b, w := metaReadyBridge(t)
	id := pushPermission(t, b, w, permissionParams(allowAlwaysOption()), 7)
	row := b.Snapshot().PendingRequests[0]
	body := capri.ClientResponse{RequestID: id, SessionID: row.SessionID, ReceivedAt: row.ReceivedAt,
		InteractionKind: row.InteractionKind, Error: "unsupported card"}
	if err := b.RespondInteraction(body); err != nil {
		t.Fatal(err)
	}
	message := w.last()
	problem, _ := message["error"].(map[string]any)
	if problem["message"] != body.Error || message["result"] != nil || len(b.Snapshot().PendingRequests) != 0 {
		t.Fatal(message)
	}
}

func TestSpecializedCardResults(t *testing.T) {
	for _, tc := range []struct {
		method         string
		valid, invalid map[string]any
	}{
		{"x.ai/exit_plan_mode", map[string]any{"outcome": "cancelled", "feedback": "revise"}, map[string]any{"outcome": "approved", "feedback": true}},
		{"x.ai/diff_review", map[string]any{"approved": false, "comments": "change"}, map[string]any{"approved": "true"}},
		{"x.ai/folder_trust/request", map[string]any{"outcome": "reject"}, map[string]any{"outcome": "approved"}},
		{"x.ai/mcp/elicit", map[string]any{"outcome": "accept", "content": map[string]any{"name": "fixture"}}, map[string]any{"outcome": "accept", "content": "raw"}},
	} {
		t.Run(tc.method, func(t *testing.T) {
			b, w := metaReadyBridge(t)
			b.forwardXaiRequest(float64(7), tc.method, map[string]any{"sessionId": "s1"})
			id := b.Snapshot().PendingRequests[0].RequestID
			if !errors.Is(b.RespondClientRequest(id, tc.invalid, ""), protocol.ErrInvalid) || w.last() != nil {
				t.Fatal("invalid answer reached native process")
			}
			if err := b.RespondClientRequest(id, tc.valid, ""); err != nil || !reflect.DeepEqual(waitForWireResponse(t, b, w, 7), tc.valid) {
				t.Fatal(err, w.last())
			}
		})
	}
}
