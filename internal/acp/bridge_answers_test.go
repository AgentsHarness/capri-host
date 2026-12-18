package acp

import (
	"errors"
	"reflect"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestNativePermissionExactOptionAndScope(t *testing.T) {
	for _, id := range []string{"allow-once", "tool", "server"} {
		t.Run(id, func(t *testing.T) {
			b, w := metaReadyBridge(t)
			params := permissionParams(map[string]any{"optionId": "allow-once", "kind": "allow_once"}, map[string]any{"optionId": "enable-always-approve", "kind": "allow_once"}, map[string]any{"optionId": "allow-always-mcp", "kind": "allow_always", "meta": map[string]any{"tool_name": "srv__list", "server_prefix": "srv"}}, rejectOnceOption())
			row := pushPermission(t, b, params, 7)
			b.forwardPermission(float64(7), "session/request_permission", params)
			if !row.PermissionMeta || row.InteractionKind != "permission" || len(b.Snapshot().PendingRequests) != 1 {
				t.Fatal(row)
			}
			wrongSession, stale, wrongKind := cancelCard(row), cancelCard(row), cancelCard(row)
			wrongSession.SessionID, stale.ReceivedAt, wrongKind.InteractionKind = "other", 1, "question"
			for _, bad := range []capri.ClientResponse{
				wrongSession, stale, wrongKind,
				{RequestID: row.RequestID, Error: "cancel"},
				acceptPermission(row, "allow_once", nil),
				cardResponse(row, map[string]any{"outcome": "cancelled", "optionId": "allow-once"}),
				acceptPermission(row, "allow-once", &capri.PermissionScope{CommandParts: []string{"ls"}}),
				acceptPermission(row, "allow-always-mcp", &capri.PermissionScope{Kind: "tool", ToolName: "other"}),
				acceptPermission(row, "allow-always-mcp", &capri.PermissionScope{Kind: "server", Server: "elsewhere"}),
			} {
				if err := b.RespondInteraction(bad); err == nil || w.last() != nil {
					t.Fatal(bad)
				}
			}
			valid := capri.PermissionResult{OptionID: "allow-once"}
			var meta any
			if id == "tool" {
				valid.OptionID = "allow-always-mcp"
				valid.Scope = &capri.PermissionScope{Kind: id, ToolName: "srv__list"}
				meta = map[string]any{"kind": id, "tool_name": "srv__list"}
			}
			if id == "server" {
				valid.OptionID = "allow-always-mcp"
				valid.Scope = &capri.PermissionScope{Kind: id, Server: "srv"}
				meta = map[string]any{"kind": id, "server": "srv"}
			}
			answer := acceptPermission(row, valid.OptionID, valid.Scope)
			if err := b.RespondInteraction(answer); err != nil {
				t.Fatal(err)
			}
			res := waitForWireResponse(t, b, w, 7)
			if res["outcome"].(map[string]any)["optionId"] != valid.OptionID || !reflect.DeepEqual(res["_meta"], meta) || b.RespondInteraction(answer) == nil {
				t.Fatal(res)
			}
		})
	}
}

func TestMCPElicitationDoesNotStartOrEndATurn(t *testing.T) {
	for _, active := range []bool{false, true} {
		b, _ := metaReadyBridge(t)
		if active {
			feedUpdate(t, b, "s1", "tool_call")
		}
		for i, id := range []string{"mcp-elicit-1", "mcp-elicit-2"} {
			feedUpdateFields(t, b, "s1", "pending_interaction", map[string]any{"kind": "mcp_elicitation", "tool_call_id": id})
			b.forwardXaiRequest(float64(i+1), "x.ai/mcp/elicit", map[string]any{"sessionId": "s1", "toolCallId": id})
		}
		pending := b.Snapshot().PendingRequests
		if len(pending) != 2 {
			t.Fatalf("pending MCP requests: %d", len(pending))
		}
		for _, row := range pending {
			if s := b.SessionStateOf("s1"); !s.AwaitingInput || !s.Busy {
				t.Fatal("MCP approval must be visible while any request is pending")
			}
			if err := b.RespondInteraction(cardResponse(row, map[string]any{"outcome": "cancel"})); err != nil {
				t.Fatal(err)
			}
			feedUpdateFields(t, b, "s1", "interaction_resolved", map[string]any{"tool_call_id": row.Params["toolCallId"]})
		}
		if s := b.SessionStateOf("s1"); s.AwaitingInput || s.Busy != active {
			t.Fatalf("after MCP approval busy=%v, awaiting=%v, want original busy=%v", s.Busy, s.AwaitingInput, active)
		}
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
		if !errors.Is(b.RespondInteraction(cardResponse(row, map[string]any{"outcome": "accepted", "answers": answers})), protocol.ErrInvalid) {
			t.Fatal(answers)
		}
	}
	result := map[string]any{"outcome": "accepted", "answers": map[string]any{"Fruit?": []any{"Pear"}, "Cities?": []any{"Tokyo", "Shanghai", "Other"}}, "annotations": map[string]any{"Cities?": map[string]any{"notes": "  Berlin\n"}}}
	if err := b.RespondInteraction(cardResponse(row, result)); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(waitForWireResponse(t, b, w, 7), result) {
		t.Fatal(w.last())
	}
	b.forwardXaiRequest(float64(8), methodAskUserQuestion, params)
	b.forwardXaiRequest(float64(9), methodAskUserQuestion, params)
	second := b.Snapshot().PendingRequests[0]
	if err := b.RespondInteraction(cancelCard(second)); err != nil || !b.SessionStateOf("s1").AwaitingInput {
		t.Fatal(err)
	}
	b.noteTurnEnd("s1")
	if len(b.Snapshot().PendingRequests) != 0 || b.SessionStateOf("s1").AwaitingInput {
		t.Fatal("pending survived terminal")
	}
}

func TestTypedPermissionProtocolError(t *testing.T) {
	b, w := metaReadyBridge(t)
	row := pushPermission(t, b, permissionParams(allowAlwaysOption()), 7)
	body := capri.ClientResponse{RequestID: row.RequestID, SessionID: row.SessionID, ReceivedAt: row.ReceivedAt,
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
			row := b.Snapshot().PendingRequests[0]
			if !errors.Is(b.RespondInteraction(cardResponse(row, tc.invalid)), protocol.ErrInvalid) || w.last() != nil {
				t.Fatal("invalid answer reached native process")
			}
			if err := b.RespondInteraction(cardResponse(row, tc.valid)); err != nil || !reflect.DeepEqual(waitForWireResponse(t, b, w, 7), tc.valid) {
				t.Fatal(err, w.last())
			}
		})
	}
}
