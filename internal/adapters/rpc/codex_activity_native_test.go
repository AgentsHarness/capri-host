package rpc_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Generate one native tool invocation against an isolated Codex app-server.
// Calls must reach the activity strip even when nobody is polling it yet.
func codexActivityFixture(t *testing.T, tool map[string]any, answer func(http.ResponseWriter, *http.Request, string, int32)) (*extensionFixture, func(string) map[string]any) {
	t.Helper()
	var count atomic.Int32
	driver := controlDriver(t, "codex", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		n := count.Add(1)
		if n != 1 {
			answer(w, r, string(body), n)
			return
		}
		tool["type"], tool["id"], tool["call_id"] = "function_call", "local-tool", "local-call"
		data, _ := json.Marshal(tool)
		w.Header().Set("Content-Type", "text/event-stream")
		for _, phase := range []string{"added", "done"} {
			fmt.Fprintf(w, `data: {"type":"response.output_item.%s","item":%s}`+"\n\n", phase, data)
		}
		fmt.Fprintf(w, `data: {"type":"response.completed","response":{"id":"fixture","status":"completed","output":[%s]}}`+"\n\n", data)
	})
	f := newExtensionFixture(t, driver, t.TempDir())
	events, unsubscribe := f.host.Subscribe()
	t.Cleanup(unsubscribe)
	if _, _, err := f.host.PromptWithOpts(f.ctx, f.target.SessionID, []capri.ContentBlock{{"type": "text", "text": "local-activity"}}, capri.PromptOpts{}); err != nil {
		t.Fatal(err)
	}
	return f, func(kind string) map[string]any {
		t.Helper()
		timeout := time.After(7 * time.Second)
		for {
			select {
			case event := <-events:
				if event["sessionId"] != f.target.SessionID {
					continue
				}
				if event["type"] == "error" {
					t.Fatal(event)
				}
				if event["type"] == kind {
					return event["update"].(map[string]any)
				}
			case <-timeout:
				t.Fatalf("missing %s after %d local requests", kind, count.Load())
			}
		}
	}
}

func TestNativeCodexChildDelivery(t *testing.T) {
	for _, queued := range []bool{false, true} {
		t.Run(fmt.Sprintf("queued=%t", queued), func(t *testing.T) {
			blocked, sent := make(chan struct{}), make(chan struct{})
			deliver := sync.OnceFunc(func() { close(sent) })
			release := sync.OnceFunc(func() { close(blocked) })
			defer release()
			child := map[string]any{"namespace": "multi_agent_v1", "name": "spawn_agent", "arguments": `{"message":"local-child-hello"}`}
			f, wait := codexActivityFixture(t, child, func(w http.ResponseWriter, r *http.Request, body string, n int32) {
				if strings.Contains(body, "local-child-hello") && !strings.Contains(body, `"type":"function_call_output"`) {
					if strings.Contains(body, "local-second") {
						deliver()
					}
					select {
					case <-blocked:
					case <-r.Context().Done():
						return
					case <-time.After(10 * time.Second):
						return
					}
				}
				controlResponse(w, n, "local-answer")
			})
			before := wait("subagent_spawned")
			id, _ := before["subagentId"].(string)
			if id == "" || before["parentSessionId"] != f.target.SessionID || before["canMessage"] != true || before["taskPreview"] != "local-child-hello" || before["childSessionId"] != nil {
				t.Fatal(before)
			}
			req := capri.ActivityRequest{RuntimeID: "codex", Target: f.second().target, SubagentMessagePayload: capri.SubagentMessagePayload{AgentAddress: id, Queue: queued, Content: []any{map[string]any{"type": "text", "text": "local-second"}}}}
			if _, err := f.host.ActivityAction(f.ctx, req, capri.SubagentMessage); err == nil {
				t.Fatal("accepted foreign parent")
			}
			req.Target = f.target
			rows, err := f.host.SessionActivity(f.ctx, req)
			if err != nil || len(rows.Subagents.Items) != 1 || rows.Subagents.Items[0].SubagentID != id {
				t.Fatal(rows, err)
			}
			reply, err := f.host.ActivityAction(f.ctx, req, capri.SubagentMessage)
			if err != nil || reply.(map[string]any)["messageId"] == nil {
				t.Fatal(reply, err)
			}
			release()
			select {
			case <-sent:
			case <-time.After(6 * time.Second):
				t.Fatal("child did not receive follow-up")
			}
			if after := wait("subagent_finished"); after["subagentId"] != id || after["status"] != "completed" || after["output"] != "local-answer" {
				t.Fatal(after)
			}
		})
	}
}

func TestNativeCodexChildImmediateResult(t *testing.T) {
	child := map[string]any{"namespace": "multi_agent_v1", "name": "spawn_agent", "arguments": `{"message":"quick-child"}`}
	fixture, wait := codexActivityFixture(t, child, func(writer http.ResponseWriter, _ *http.Request, body string, index int32) {
		if strings.Contains(body, "quick-child") && !strings.Contains(body, `"type":"function_call_output"`) {
			controlResponse(writer, index, "quick-result")
			return
		}
		controlResponse(writer, index, "parent-result")
	})
	spawn := wait("subagent_spawned")
	finish := wait("subagent_finished")
	if spawn["taskPreview"] != "quick-child" || finish["subagentId"] != spawn["subagentId"] || finish["status"] != "completed" || finish["output"] != "quick-result" {
		t.Fatal(spawn, finish)
	}
	page, err := fixture.host.SessionUpdates(fixture.ctx, fixture.target.SessionID, fixture.target.Cwd)
	if err != nil {
		t.Fatal(err)
	}
	history, err := json.Marshal(page.Updates)
	if err != nil || strings.Count(string(history), `"sessionUpdate":"subagent_spawned"`) != 1 || strings.Count(string(history), `"sessionUpdate":"subagent_finished"`) != 1 || strings.Count(string(history), `"output":"quick-result"`) != 1 {
		t.Fatalf("missing or duplicated child result: %s, %v", history, err)
	}
}

func TestNativeCodexChildCancellation(t *testing.T) {
	child := map[string]any{"namespace": "multi_agent_v1", "name": "spawn_agent", "arguments": `{"message":"local-child-cancel"}`}
	release := make(chan struct{})
	defer close(release)
	f, wait := codexActivityFixture(t, child, func(w http.ResponseWriter, r *http.Request, body string, n int32) {
		if strings.Contains(body, "local-child-cancel") && !strings.Contains(body, `"type":"function_call_output"`) {
			select {
			case <-release:
			case <-r.Context().Done():
			}
			return
		}
		controlResponse(w, n, "returned")
	})
	id := wait("subagent_spawned")["subagentId"].(string)
	req := capri.ActivityRequest{RuntimeID: "codex", Target: f.target, SubagentID: id}
	if _, err := f.host.ActivityAction(f.ctx, req, capri.SubagentCancel); err != nil {
		t.Fatal(err)
	}
	if after := wait("subagent_finished"); after["subagentId"] != id || after["status"] != "cancelled" {
		t.Fatal(after)
	}
}

func TestNativeCodexBackgroundTerminal(t *testing.T) {
	tool := map[string]any{"name": "exec_command", "arguments": `{"cmd":"echo initial && sleep 0.5 && echo live-log && sleep 15","yield_time_ms":100}`}
	f, wait := codexActivityFixture(t, tool, func(w http.ResponseWriter, _ *http.Request, _ string, n int32) {
		controlResponse(w, n, "returned")
	})
	before := wait("task_backgrounded")
	id, _ := before["taskId"].(string)
	if id == "" || before["toolCallId"] != "local-call" || before["sessionId"] != f.target.SessionID || !strings.Contains(fmt.Sprint(before["command"]), "sleep 15") {
		t.Fatal(before)
	}
	for f.host.SessionStateOf(f.target.SessionID).Busy {
		select {
		case <-time.After(10 * time.Millisecond):
		case <-f.ctx.Done():
			t.Fatal(f.ctx.Err())
		}
	}
	change := capri.ArchiveChange{SessionID: f.target.SessionID, Cwd: f.target.Cwd, RuntimeID: "codex", Action: capri.ArchiveSession}
	if _, err := f.host.ChangeArchive(f.ctx, change); !errors.Is(err, protocol.ErrBusy) {
		t.Fatalf("live terminal should hold the idle parent open: %v", err)
	}
	req := capri.ActivityRequest{RuntimeID: "codex", Target: f.target, TaskID: id}
	deadline := time.Now().Add(3 * time.Second)
	for {
		output, err := f.host.ActivityAction(f.ctx, req, capri.TaskOutput)
		if err != nil || output.(*capri.TaskLog).TaskID != id {
			t.Fatal(output, err)
		}
		if strings.Contains(output.(*capri.TaskLog).Output, "live-log") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("missing output while running", output)
		}
		time.Sleep(50 * time.Millisecond)
	}
	result, err := f.host.ActivityAction(f.ctx, req, capri.TaskKill)
	if err != nil || result.(capri.TaskKillResult).Outcome != capri.TaskKilled {
		t.Fatal(result, err)
	}
	if after := wait("task_completed"); after["taskId"] != id || after["toolCallId"] != before["toolCallId"] || after["running"] != false || after["failed"] != true {
		t.Fatal(after)
	} else if !strings.Contains(fmt.Sprint(after["output"]), "initial\nlive-log") {
		t.Fatal("missing final output", after)
	}
}
