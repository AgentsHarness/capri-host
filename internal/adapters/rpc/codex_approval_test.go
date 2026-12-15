package rpc

import (
	"context"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/response"
)

func TestCodexApprovalReplies(t *testing.T) {
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	driver := &Driver{Kind: "codex", Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=codex"}}
	type card struct {
		answer  protocol.Answer
		details []string
		options []string
	}
	cards := make(chan card, 16)
	sink := protocol.Sink{Ask: func(req protocol.Interaction, reply func(protocol.Answer) error) {
		var want card
		select {
		case want = <-cards:
		default:
			t.Errorf("unexpected approval: %+v", req)
		}
		var ids []string
		for _, option := range req.Options {
			ids = append(ids, option.ID)
		}
		if req.Kind != protocol.Permission || !response.Valid(req) || !slices.Equal(ids, want.options) {
			t.Errorf("invalid approval, expected %v, got %+v", want.options, req)
		}
		for _, detail := range want.details {
			if !strings.Contains(req.Title, detail) {
				t.Errorf("missing %q in approval %s", detail, req.Title)
			}
		}
		if err := reply(want.answer); err != nil {
			t.Error(err)
		}
	}}
	p, opened, err := driver.Open(ctx, protocol.OpenOptions{ID: "capri", Cwd: t.TempDir()}, sink)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var requests []object
	add := func(method string, params object, want card, result object) {
		if want.options != nil {
			cards <- want
		}
		id := len(requests) + 1
		params["threadId"] = opened.NativeID
		requests = append(requests, object{
			"frame": object{"method": "item/" + method + "/requestApproval", "id": id, "params": params},
			"want":  object{"jsonrpc": "2.0", "id": id, "result": result},
		})
	}
	profile := object{"network": object{"enabled": true}, "fileSystem": object{
		"read": []string{"/tmp/a"}, "write": []string{"/tmp/b"},
		"entries": []object{{"access": "deny", "path": object{"type": "glob_pattern", "pattern": "*.key"}}},
	}}
	denied := object{"permissions": object{}, "scope": "turn"}
	for _, answer := range []protocol.Answer{{OptionID: "accept"}, {OptionID: "decline"}, {Cancelled: true}, {Cancelled: true, OptionID: "accept"}, {OptionID: "acceptForSession"}} {
		want := denied
		if answer.OptionID == "accept" && !answer.Cancelled {
			want = object{"permissions": profile, "scope": "turn"}
		}
		add("permissions", object{"permissions": profile, "cwd": "/project", "reason": "Inspect", "environmentId": "env-1"}, card{
			answer: answer, options: []string{"accept", "decline"},
			details: []string{"/project", "env-1", "Inspect", "/tmp/a", "/tmp/b", "deny", "*.key", "network", "true"},
		}, want)
	}
	add("permissions", object{"permissions": object{"unknown": true}}, card{}, denied)
	add("commandExecution", object{
		"command": "ls", "cwd": "/project", "reason": "Check", "networkApprovalContext": object{"host": "example.test", "protocol": "https"},
		"additionalPermissions": profile,
		"availableDecisions":    []any{"decline", object{"acceptWithExecpolicyAmendment": object{}}, "acceptForSession", "cancel"},
	}, card{answer: protocol.Answer{OptionID: "acceptForSession"}, options: []string{"decline", "acceptForSession", "cancel"}, details: []string{"ls", "Check", "/project", "https://example.test", "*.key"}}, object{"decision": "acceptForSession"})
	add("commandExecution", object{"kind": "humanCommand", "availableDecisions": []string{"acceptForSession", "accept", "cancel"}},
		card{answer: protocol.Answer{OptionID: "acceptForSession"}, options: []string{"accept", "cancel", "decline"}}, object{"decision": "cancel"})
	add("commandExecution", object{"availableDecisions": []string{"decline", "cancel"}},
		card{answer: protocol.Answer{OptionID: "accept"}, options: []string{"decline", "cancel"}}, object{"decision": "decline"})
	add("commandExecution", object{"availableDecisions": []string{"accept", "cancel"}},
		card{answer: protocol.Answer{OptionID: "accept", Cancelled: true}, options: []string{"accept", "cancel", "decline"}}, object{"decision": "cancel"})
	add("commandExecution", object{"command": "printf capri", "availableDecisions": []any{"accept", object{"acceptWithExecpolicyAmendment": object{}}, "cancel"}},
		card{answer: protocol.Answer{OptionID: "decline"}, options: []string{"accept", "cancel", "decline"}, details: []string{"printf capri"}}, object{"decision": "decline"})
	for _, decision := range []string{"accept", "decline", "cancel"} {
		add("fileChange", object{"grantRoot": "/outside", "reason": "Edit"}, card{answer: protocol.Answer{OptionID: decision},
			options: []string{"accept", "decline", "cancel"}, details: []string{"/outside", "Edit", "本会话"}}, object{"decision": decision})
	}
	if _, err := call(driver.client, ctx, "fixture/ask", object{"requests": requests}); err != nil {
		t.Fatal(err)
	}
	if len(cards) != 0 {
		t.Fatal("missing approval requests", len(cards))
	}
}

func TestCodexPermissionDetails(t *testing.T) {
	profile := object{"network": object{"enabled": true}, "fileSystem": object{
		"read": []string{"/example"}, "write": []string{"/out"},
		"entries": []object{{"access": "read", "path": object{"type": "path", "path": "/example"}}},
	}}
	if details := codexPermissionDetails(profile); details != "允许网络访问\n读取：/example\n写入：/out" {
		t.Fatal(details)
	}
}

func TestCodexContextAndWithdrawal(t *testing.T) {
	var events []protocol.Event
	var withdrawn []string
	p := &peer{sink: protocol.Sink{
		Emit:                func(event protocol.Event) { events = append(events, event) },
		WithdrawInteraction: func(id string) { withdrawn = append(withdrawn, id) },
	}}
	update := func(last object, window any) {
		usage := object{"last": last, "total": object{"totalTokens": 9911}, "modelContextWindow": window}
		if !p.codexEvent("thread/tokenUsage/updated", object{"tokenUsage": usage}, nil) {
			t.Fatal("usage not handled")
		}
	}
	update(object{"totalTokens": 74}, 200000)
	update(object{"totalTokens": 0}, nil)
	update(object{"totalTokens": -1}, 123)
	update(nil, 123)
	update(object{"totalTokens": "39"}, 123)
	if len(events) != 2 {
		t.Fatal(events)
	}
	for i, want := range []int64{74, 0} {
		event := events[i]
		if event.Type != protocol.Usage || event.Usage != nil || event.Context == nil || event.Context.Used == nil || *event.Context.Used != want || event.Context.Size != []int64{200000, 0}[i] {
			t.Fatal(event)
		}
	}
	for _, id := range []any{float64(7), "7", nil} {
		p.codexEvent("serverRequest/resolved", object{"requestId": id}, nil)
	}
	if !slices.Equal(withdrawn, []string{"float64:7", "string:7"}) {
		t.Fatal(withdrawn)
	}
}
