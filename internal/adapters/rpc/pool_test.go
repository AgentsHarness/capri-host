package rpc

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// The child speaks the two native protocols over real pipes. Unexpected
// methods fail immediately, including creating a fresh thread on recovery.
func TestMain(m *testing.M) {
	if kind := os.Getenv("CAPRI_TEST_RPC_CHILD"); kind != "" {
		serveRPC(kind, os.Getenv("CAPRI_TEST_RPC_RESUME") == "1")
		return
	}
	os.Exit(m.Run())
}

func serveRPC(kind string, resume bool) {
	if kind == "codex" && len(os.Args) == 2 && os.Args[1] == "--version" {
		os.Stdout.WriteString("codex-cli 0.123.0-beta.2\n")
		return
	}
	const native = "same-native-id"
	// A probe must use temporary session storage even alongside a live peer.
	preview := false
	selected := "alpha"
	readRevision := ""
	for _, arg := range os.Args {
		if filepath.Base(arg) == "preview.yml" {
			patch, err := os.ReadFile(arg)
			if err != nil || !strings.Contains(string(patch), "sessionPersistence: true") {
				return
			}
			preview, resume = true, false
		}
	}
	out := json.NewEncoder(os.Stdout)
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		var frame object
		if json.Unmarshal(scanner.Bytes(), &frame) != nil {
			return
		}
		params, _ := frame["params"].(object)
		result := object{}
		switch frame["method"] {
		case "fixture/ask":
			for _, item := range params["requests"].([]any) {
				request := item.(object)
				if out.Encode(request["frame"]) != nil || !scanner.Scan() {
					return
				}
				var answer object
				if json.Unmarshal(scanner.Bytes(), &answer) != nil || !reflect.DeepEqual(answer, request["want"]) {
					return
				}
			}
		case "initialize":
			if kind == "codex" && !reflect.DeepEqual(params["clientInfo"], object{"name": "codex-tui", "version": "0.123.0-beta.2"}) {
				out.Encode(object{"id": frame["id"], "error": object{"code": -32602, "message": "unexpected Codex clientInfo"}})
				continue
			}
			result["protocolVersion"] = 1
			result["agentCapabilities"] = object{"promptCapabilities": object{"image": true}}
		case "initialized":
			continue
		case "thread/search/stream":
			if query := params["searchTerm"]; query != "wait" {
				code := -32601
				if query == "denied" {
					code = -32000
				}
				out.Encode(object{"id": frame["id"], "error": object{"code": code, "message": "denied"}})
				continue
			}
			for _, requestID := range []any{"previous", frame["id"]} {
				data := []object{
					{"thread": object{"id": native, "cwd": "/repo"}, "snippet": requestID},
					{"thread": object{"id": "child", "cwd": "/repo", "parentThreadId": native}},
				}
				out.Encode(object{"method": "thread/search/partial", "params": object{"requestId": requestID, "data": data}})
			}
			var stop object
			if !scanner.Scan() || json.Unmarshal(scanner.Bytes(), &stop) != nil || stop["method"] != "thread/search/stream/cancel" || stop["params"].(object)["requestId"] != frame["id"] {
				return
			}
			frame = stop
		case "thread/search":
			result["data"] = []object{{"thread": object{"id": native, "cwd": "/repo"}, "snippet": params["searchTerm"]}}
		case "collaborationMode/list":
			result = object{"data": []any{}}
		case "turn/settings/update":
			if params["threadId"] != native || params["approvalsReviewer"] != "auto_review" || len(params) != 3 {
				return
			}
			switch params["turnId"] {
			case "expired":
				result = object{"status": "targetUnavailable"}
			case "legacy":
				out.Encode(object{"id": frame["id"], "error": object{"code": -32601, "message": "method not found"}})
				continue
			default:
				return
			}
		case "config/read":
			result = object{"config": object{"model_reasoning_effort": "high"}}
		case "_capri/modelInfo":
			if kind != "dsh" || params["sessionId"] != native {
				return
			}
			result = object{"sessionId": native, "modelId": selected, "supportsImages": selected == "alpha", "contextWindow": 8192}
			if selected == "beta" {
				result["contextWindow"] = 65536
			}
		case "_capri/modes":
			result = object{"permission": "workspace-write", "options": []any{object{"value": "workspace-write", "name": "workspace-write"}}, "plan": false}
		case "model/list":
			if params["cursor"] == nil {
				result = object{"data": []any{object{"model": "hidden", "hidden": true}}, "nextCursor": "second"}
			} else if params["cursor"] == "second" {
				result = object{"data": []any{object{"model": "alpha", "displayName": "Alpha", "isDefault": true, "defaultReasoningEffort": "high", "inputModalities": []any{"text"}, "supportedReasoningEfforts": []any{object{"reasoningEffort": "high"}}}}}
			} else {
				return
			}
		case "thread/start", "thread/resume":
			if kind != "codex" || resume != (frame["method"] == "thread/resume") || resume && params["threadId"] != native {
				return
			}
			result = object{"thread": object{"id": native}, "model": "alpha", "reasoningEffort": "high"}
		case "session/new", "session/resume":
			if kind != "dsh" || resume != (frame["method"] == "session/resume") || resume && params["sessionId"] != native {
				return
			}
			models := []any{object{"value": "alpha", "name": "Alpha"}, object{"value": "beta", "name": "Alpha"}}
			result = object{"sessionId": native, "configOptions": []any{
				object{"id": "model", "currentValue": "alpha", "options": []any{object{"group": "p", "options": models}}},
				object{"id": "reasoning_effort", "currentValue": "high", "options": []any{object{"value": "high", "name": "High"}}},
			}}
		case "session/set_config_option":
			if !preview || params["sessionId"] != native || params["configId"] != "model" || params["value"] != "beta" {
				return
			}
			selected = "beta"
			result = object{"configOptions": []any{
				object{"id": "model", "currentValue": "beta"},
				object{"id": "reasoning_effort", "currentValue": "low", "options": []any{object{"value": "low", "name": "Low"}}},
			}}
		case "turn/start":
			if params["threadId"] != native || params["model"] != "alpha" {
				return
			}
			result = object{"turn": object{"id": "turn-native"}}
			out.Encode(object{"method": "turn/started", "params": object{"threadId": native, "turn": result["turn"]}})
			out.Encode(object{"method": "item/agentMessage/delta", "params": object{"threadId": native, "delta": "hello"}})
			// The turn finishes before the start reply. An older unread
			// position stays put even though the revision advances.
			receipt := object{"firstUnread": object{"type": "turn", "turnId": "older"}, "revision": "new"}
			out.Encode(object{"method": "thread/readState/changed", "params": object{"threadId": native, "readState": receipt}})
			out.Encode(object{"method": "turn/completed", "params": object{"threadId": native, "turn": object{"id": "turn-native", "status": "completed"}}})
		case "thread/readState/update":
			if params["threadId"] != native || params["operation"].(object)["type"] != "read" || readRevision != "" {
				return
			}
			readRevision = params["expectedRevision"].(string)
		case "fixture/readRevision":
			result["revision"] = readRevision
		case "session/prompt":
			if params["sessionId"] != native {
				return
			}
			if os.Getenv("CAPRI_TEST_RPC_CANCEL") == "1" {
				var cancel object
				if !scanner.Scan() || json.Unmarshal(scanner.Bytes(), &cancel) != nil || cancel["method"] != "session/cancel" {
					return
				}
				result["stopReason"] = "cancelled"
				break
			}
			update := object{"sessionUpdate": "agent_message_chunk", "content": object{"type": "text", "text": "hello"}}
			out.Encode(object{"method": "session/update", "params": object{"sessionId": native, "update": update}})
			result["stopReason"] = "end_turn"
		default:
			return
		}
		if out.Encode(object{"jsonrpc": "2.0", "id": frame["id"], "result": result}) != nil {
			return
		}
	}
}

func TestDSHImmediateCancel(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	driver := &Driver{Kind: "dsh", Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=dsh", "CAPRI_TEST_RPC_CANCEL=1"}}
	events := make(chan protocol.Event, 1)
	peer, _, err := driver.Open(ctx, protocol.OpenOptions{Cwd: t.TempDir()}, protocol.Sink{Emit: func(event protocol.Event) { events <- event }})
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	prompt := protocol.Prompt{ID: "cancel-me", Blocks: []capri.ContentBlock{{"type": "text", "text": "wait"}}}
	if err := peer.Start(ctx, prompt); err != nil {
		t.Fatal(err)
	}
	if err := peer.Cancel(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-events:
		if got.Type != protocol.Cancelled || got.TurnID != prompt.ID {
			t.Fatal(got)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestNativeRPCInteractions(t *testing.T) {
	for _, kind := range []string{"codex", "dsh"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			bin, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			driver := &Driver{Kind: kind, Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=" + kind}}
			asked := make(chan protocol.Interaction, 3)
			sink := protocol.Sink{Ask: func(req protocol.Interaction, reply func(protocol.Answer) error) {
				asked <- req
				answer := protocol.Answer{Cancelled: true}
				if req.Kind == protocol.Question {
					answer = protocol.Answer{Value: "custom"}
				}
				if kind == "dsh" {
					answer = protocol.Answer{OptionID: req.Options[1].ID}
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
			request := func(id any, method string, params, result object) object {
				return object{"frame": object{"id": id, "method": method, "params": params}, "want": object{"jsonrpc": "2.0", "id": id, "result": result}}
			}
			requests := []object{request(7, "session/request_permission", object{"sessionId": opened.NativeID, "options": []object{{"optionId": "a", "name": "same"}, {"optionId": "b", "name": "same"}}}, object{"outcome": object{"outcome": "selected", "optionId": "b"}})}
			if kind == "codex" {
				requests = []object{
					request(7, "item/commandExecution/requestApproval", object{"threadId": opened.NativeID}, object{"decision": "decline"}),
					request("7", "item/tool/requestUserInput", object{"threadId": opened.NativeID, "questions": []object{{"id": "q", "question": "which?"}}}, object{"answers": object{"q": object{"answers": []string{"custom"}}}}),
				}
			}
			if _, err := call(driver.client, ctx, "fixture/ask", object{"requests": requests}); err != nil {
				t.Fatal(err)
			}
			if len(asked) != len(requests) {
				t.Fatal("unexpected native reply count")
			}
			first := <-asked
			if first.Kind != protocol.Permission || first.NativeID == "" || len(asked) > 0 && (<-asked).NativeID == first.NativeID {
				t.Fatal(first)
			}
		})
	}
}

func TestCodexFastAndPersistent(t *testing.T) {
	if !codexSupportsFast(object{"serviceTiers": []any{object{"id": "priority"}}}) ||
		!codexSupportsFast(object{"additionalSpeedTiers": []any{"fast"}}) ||
		codexSupportsFast(object{"serviceTiers": []any{object{"id": "flex"}}}) {
		t.Fatal("incorrect Fast availability")
	}
	connection := &peer{driver: &Driver{Kind: "codex"}, permission: defaultCodexPermission}
	params, err := connection.codexTurnSettings()
	if _, exists := params["serviceTier"]; err != nil || exists {
		t.Fatal("unexpected tier override", params, err)
	}
	choice := capri.SetModelRequest{ModelID: "alpha", ReasoningEffort: "persistent", Fast: new(true)}
	if _, err := connection.SetModelOptions(t.Context(), choice); err != nil {
		t.Fatal(err)
	}
	params, err = connection.codexTurnSettings()
	if err != nil || params["serviceTier"] != "priority" || params["effort"] != "persistent" {
		t.Fatal(params, err)
	}
	choice.Fast = new(false)
	if _, err := connection.SetModelOptions(t.Context(), choice); err != nil {
		t.Fatal(err)
	}
	params, err = connection.codexTurnSettings()
	if tier, exists := params["serviceTier"]; err != nil || !exists || tier != nil || params["effort"] != "persistent" {
		t.Fatal(params, err)
	}
}

func TestNativeRPCResumeAndTurn(t *testing.T) {
	for _, kind := range []string{"codex", "dsh"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			bin, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			driver := &Driver{Kind: kind, Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=" + kind}}
			preview, err := driver.Preview(ctx)
			if err != nil || preview.CurrentModelID != "alpha" || preview.ReasoningEffort != "high" || driver.client != nil || len(driver.peers) != 0 {
				t.Fatal("preview changed the selection or attached a session", preview, err)
			}
			if kind == "dsh" && (len(preview.AvailableModels) != 2 || preview.AvailableModels[1].DefaultEffort != "low") {
				t.Fatal("missing inactive model's effort", preview)
			}
			events := make(chan protocol.Event, 4)
			sink := protocol.Sink{Emit: func(event protocol.Event) { events <- event }}
			opts := protocol.OpenOptions{ID: "capri-id", Cwd: t.TempDir()}
			first, opened, err := driver.Open(ctx, opts, sink)
			if err != nil {
				t.Fatal(err)
			}
			first.Close()
			if opened.NativeID != "same-native-id" || opened.Model != "alpha" {
				t.Fatal(opened)
			}
			driver.Env = append(driver.Env, "CAPRI_TEST_RPC_RESUME=1")
			opts.NativeID, opts.Model, opts.Effort = opened.NativeID, opened.Model, opened.Effort
			second, restored, err := driver.Open(ctx, opts, sink)
			if err != nil {
				t.Fatal(err)
			}
			defer second.Close()
			if restored != opened {
				t.Fatalf("resume changed identity or model: %+v", restored)
			}
			catalog, err := second.(protocol.Models).Models(ctx)
			if err != nil || catalog.CurrentModelID != "alpha" || catalog.ReasoningEffort != "high" || len(catalog.AvailableModels) == 0 {
				t.Fatal(catalog, err)
			}
			firstModel := catalog.AvailableModels[0]
			if firstModel.ModelID != "alpha" || len(firstModel.ReasoningEfforts) != 1 || firstModel.ReasoningEfforts[0] != "high" {
				t.Fatal(firstModel)
			}
			if kind == "codex" && (len(catalog.AvailableModels) != 1 || firstModel.SupportsImages == nil || *firstModel.SupportsImages) {
				t.Fatal(catalog)
			}
			if kind == "dsh" && (catalog.SupportsImages == nil || !*catalog.SupportsImages || len(catalog.AvailableModels) != 2 || !slices.Equal(catalog.AvailableModels[1].ReasoningEfforts, []string{"low"})) {
				t.Fatal(catalog)
			}
			if kind == "dsh" {
				for _, data := range []capri.ModelCatalog{preview, catalog} {
					active, inactive := data.AvailableModels[0], data.AvailableModels[1]
					if active.SupportsImages == nil || !*active.SupportsImages || active.ContextWindow != 8192 ||
						inactive.SupportsImages == nil || *inactive.SupportsImages || inactive.ContextWindow != 65536 {
						t.Fatal("model metadata mixed up two identically named models", data)
					}
				}
			}
			if kind == "codex" {
				// An unsolicited turn on the same thread must not consume
				// the one read update accepted by the fixture.
				deliver := func(method string, params object) {
					params["threadId"] = opened.NativeID
					driver.receive(driver.client, object{"method": method, "params": params})
				}
				deliver("turn/started", object{"turn": object{"id": "older"}})
				deliver("thread/readState/changed", object{"readState": object{
					"firstUnread": object{"type": "turn", "turnId": "older"}, "revision": "foreign",
				}})
				deliver("turn/completed", object{"turn": object{"id": "older", "status": "completed"}})
				if got := <-events; got.Type != protocol.Done {
					t.Fatal(got)
				}
			}
			prompt := protocol.Prompt{ID: "capri-turn", Blocks: []capri.ContentBlock{{"type": "text", "text": "hello"}}}
			if err := second.Start(ctx, prompt); err != nil {
				t.Fatal(err)
			}
			for _, want := range []protocol.Kind{protocol.Text, protocol.Done} {
				select {
				case got := <-events:
					if got.Type != want || want == protocol.Text && got.Text != "hello" {
						t.Fatalf("expected %s, got %+v", want, got)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			if kind == "codex" {
				for {
					result, err := call(driver.client, ctx, "fixture/readRevision", object{})
					if err != nil {
						t.Fatal(err)
					}
					if result["revision"] != "" {
						if result["revision"] != "new" {
							t.Fatal("wrong read revision", result)
						}
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
		})
	}
}
