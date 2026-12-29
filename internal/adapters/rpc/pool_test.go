package rpc

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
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
	native := "same-native-id"
	if kind == "agy" && os.Getenv("CAPRI_TEST_AGY_CHILD") == "1" {
		native = "forked-native-id"
	}
	if kind == "agy" && os.Getenv("CAPRI_TEST_AGY_NATIVE") != "" {
		native = os.Getenv("CAPRI_TEST_AGY_NATIVE")
	}
	if kind == "agy" && os.Getenv("CAPRI_TEST_AGY_DELETE") != "" {
		serveAGYDelete()
		return
	}
	if kind == "agy" && len(os.Args) == 2 && os.Args[1] == "models" {
		if trace := os.Getenv("CAPRI_TEST_PREVIEW_TRACE"); trace != "" {
			if file, err := os.OpenFile(trace, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600); err == nil {
				file.WriteString("models\n")
				file.Close()
			}
		}
		time.Sleep(80 * time.Millisecond)
		os.Stdout.WriteString("alpha-high\tAlpha (High)\nalpha-low\tAlpha (Low)\ngemini-pro-orchestrator-neon\tOrchestrator (Neon)\n")
		return
	}
	if kind == "agy" && !reflect.DeepEqual(os.Args[1:], []string{"acp"}) {
		return
	}
	const selected = "alpha"
	agyModel, agyLevel, agyMode := "alpha", "high", "default"
	agyNextSeq := 0
	readRevision := ""
	out := json.NewEncoder(os.Stdout)
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		var frame object
		if json.Unmarshal(scanner.Bytes(), &frame) != nil {
			return
		}
		if trace := os.Getenv("CAPRI_TEST_PREVIEW_TRACE"); trace != "" {
			file, err := os.OpenFile(trace, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
			if err != nil {
				return
			}
			file.WriteString(frame["method"].(string) + "\n")
			file.Close()
		}
		params, _ := frame["params"].(object)
		if kind == "agy" && params["cwd"] != nil {
			dir, err := os.Getwd()
			if err != nil || !protocol.SameWorkspace(dir, params["cwd"].(string)) {
				return
			}
		}
		if kind == "agy" && params["cwd"] != nil && os.Getenv("CAPRI_TEST_AGY_EXTRA") != "" {
			dirs, ok := params["additionalDirectories"].([]any)
			if !ok || len(dirs) != 1 || dirs[0] != os.Getenv("CAPRI_TEST_AGY_EXTRA") {
				return
			}
		}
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
			if kind == "agy" && os.Getenv("CAPRI_TEST_AGY_FORM") == "1" {
				caps := params["clientCapabilities"].(object)
				if !reflect.DeepEqual(caps["elicitation"], object{"form": object{}}) {
					return
				}
			}
			if kind == "codex" && !reflect.DeepEqual(params["clientInfo"], object{"name": "codex-tui", "version": "0.123.0-beta.2"}) {
				out.Encode(object{"id": frame["id"], "error": object{"code": -32602, "message": "unexpected Codex clientInfo"}})
				continue
			}
			result["protocolVersion"] = 1
			result["agentCapabilities"] = object{"promptCapabilities": object{"image": true}, "sessionCapabilities": object{"fork": object{}, "additionalDirectories": object{}}}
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
		case "thread/backgroundTerminals/list":
			if kind != "codex" || params["threadId"] != native {
				return
			}
			result = object{"data": []any{}}
		case "_capri/activity/taskList":
			if kind != "dsh" || params["sessionId"] != native {
				return
			}
			result = object{"sessionId": native, "items": []any{}}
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
			if os.Getenv("CAPRI_TEST_REJECT_MODES") == "1" {
				out.Encode(object{"id": frame["id"], "error": object{"code": -32000, "message": "presets unavailable"}})
				continue
			}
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
			if (kind != "dsh" && kind != "agy") || resume != (frame["method"] == "session/resume") || resume && params["sessionId"] != native {
				return
			}
			sid := native
			if kind == "agy" && os.Getenv("CAPRI_TEST_AGY_MULTI") == "1" {
				if frame["method"] == "session/new" {
					agyNextSeq++
					sid = fmt.Sprintf("00000000-0000-0000-0000-%012d", agyNextSeq)
				} else if reqID, _ := params["sessionId"].(string); reqID != "" {
					sid = reqID
				}
			}
			models := []any{object{"value": "alpha", "name": "Alpha"}, object{"value": "beta", "name": "Alpha"}}
			result = object{"sessionId": sid, "configOptions": []any{
				object{"id": "model", "currentValue": "alpha", "options": []any{object{"group": "p", "options": models}}},
				object{"id": "reasoning_effort", "currentValue": "high", "options": []any{object{"value": "high", "name": "High"}}},
			}}
			if kind == "agy" {
				if os.Getenv("CAPRI_TEST_AGY_FULL") == "1" {
					result["models"] = agyFullAvailableModels()
					result["configOptions"] = agyFullOptions(agyModel, agyLevel, agyMode)
				} else {
					result["configOptions"] = agyOptions("high", "default")
				}
				if os.Getenv("CAPRI_TEST_AGY_OPS") == "1" {
					commands := object{"sessionUpdate": "available_commands_update", "availableCommands": []object{{"name": "compact"}}}
					out.Encode(object{"method": "session/update", "params": object{"sessionId": sid, "update": commands}})
				}
				if os.Getenv("CAPRI_TEST_AGY_MULTI") == "1" {
					commands := object{"sessionUpdate": "available_commands_update", "availableCommands": []object{{"name": "cmd-" + sid}}}
					out.Encode(object{"method": "session/update", "params": object{"sessionId": sid, "update": commands}})
				}
			}
		case "session/close":
			if kind != "dsh" && kind != "agy" {
				return
			}
		case "session/set_config_option":
			if kind != "agy" || params["sessionId"] != native {
				return
			}
			if os.Getenv("CAPRI_TEST_AGY_FULL") == "1" {
				val, _ := params["value"].(string)
				switch params["configId"] {
				case "model":
					agyModel = val
					if agyModel == "gemini-pro-orchestrator-neon" {
						agyLevel = ""
					} else if agyLevel == "" {
						agyLevel = "medium"
					}
				case "thought_level":
					agyLevel = val
				case "mode":
					agyMode = val
				default:
					return
				}
				result["configOptions"] = agyFullOptions(agyModel, agyLevel, agyMode)
			} else {
				switch params["configId"] {
				case "thought_level":
					result["configOptions"] = agyOptions(params["value"], "default")
				case "mode":
					result["configOptions"] = agyOptions("low", params["value"])
				default:
					return
				}
			}
		case "session/list":
			if kind != "agy" {
				return
			}
			result["sessions"] = []any{object{"sessionId": native, "cwd": os.Getenv("CAPRI_TEST_AGY_CWD"), "title": "Example", "updatedAt": "2026-03-02T10:00:00Z"}}
		case "session/load":
			if kind != "agy" || params["sessionId"] != native || params["cwd"] != os.Getenv("CAPRI_TEST_AGY_CWD") {
				return
			}
			if os.Getenv("CAPRI_TEST_AGY_OPS") == "1" {
				compact := object{"sessionUpdate": "user_message_chunk", "content": object{"type": "text", "text": "/compact"}}
				out.Encode(object{"method": "session/update", "params": object{"sessionId": native, "update": compact}})
			}
			firstUser := true
			for i, role := range []string{"user", "agent", "user", "agent"} {
				cursor := "cursor-1"
				if i > 1 {
					cursor = "cursor-2"
				}
				text := role
				if role == "user" && firstUser {
					text = cmp.Or(os.Getenv("CAPRI_TEST_AGY_USER_TEXT"), role)
					firstUser = false
				}
				update := object{"messageId": cursor + "-message", "sessionUpdate": role + "_message_chunk", "content": object{"type": "text", "text": text}}
				if os.Getenv("CAPRI_TEST_AGY_FORK_LATEST") == "1" {
					update["messageId"] = cursor + "-" + strconv.Itoa(os.Getpid())
				}
				out.Encode(object{"method": "session/update", "params": object{"sessionId": native, "update": update}})
				if os.Getenv("CAPRI_TEST_AGY_FORK") == "1" && role == "agent" {
					out.Encode(object{"method": "session/update", "params": object{"sessionId": native, "update": object{
						"sessionUpdate": "cursor_update", "cursorId": cursor,
						"capabilities": object{"fork": object{}},
						"anchor":       object{"type": "agent_message", "messageId": cursor + "-message", "position": "after"},
					}}})
				}
			}
			result["sessionId"] = native
		case "session/fork":
			if kind != "agy" || params["sessionId"] != native || params["cwd"] != os.Getenv("CAPRI_TEST_AGY_CWD") || os.Getenv("CAPRI_TEST_AGY_FORK") == "1" && params["cursorId"] != "cursor-1" || os.Getenv("CAPRI_TEST_AGY_FORK_LATEST") == "1" && params["cursorId"] != nil {
				return
			}
			result["sessionId"] = "forked-native-id"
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
			if os.Getenv("CAPRI_TEST_AGY_OPS") == "1" {
				serveAGYPrompt(scanner, out, frame, native)
				continue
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

func TestLocalPreviewDoesNotStartAgent(t *testing.T) {
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"codex", "dsh"} {
		home := t.TempDir()
		trace := filepath.Join(home, "requests")
		d := &Driver{Kind: kind, Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=" + kind, "CAPRI_TEST_PREVIEW_TRACE=" + trace, "CODEX_HOME=" + home, "DSH_HOME=" + home}}
		for range 2 {
			if catalog, err := d.Preview(t.Context()); err != nil || len(catalog.AvailableModels) != 0 {
				t.Fatal(catalog, err)
			}
			if modes, err := d.PreviewModes(t.Context()); err != nil || modes.Permission != "workspace-write" || len(modes.Options) < 3 {
				t.Fatal(modes, err)
			}
		}
		if _, err := os.Stat(trace); !os.IsNotExist(err) {
			t.Fatal("preview sent an RPC")
		}
	}
}

func TestACPImmediateCancel(t *testing.T) {
	for _, kind := range []string{"dsh", "agy"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			bin, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			driver := &Driver{Kind: kind, Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=" + kind, "CAPRI_TEST_RPC_CANCEL=1"}}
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

		})
	}
}

func TestNativeRPCInteractions(t *testing.T) {
	for _, kind := range []string{"codex", "dsh", "agy"} {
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
				if kind != "codex" {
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
			if _, err := call(p.(*peer).client, ctx, "fixture/ask", object{"requests": requests}); err != nil {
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
	for _, kind := range []string{"codex", "dsh", "agy"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			bin, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			driver := &Driver{Kind: kind, Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=" + kind}}
			driver.Env = append(driver.Env, "DSH_HOME="+t.TempDir())
			events := make(chan protocol.Event, 4)
			sink := protocol.Sink{Emit: func(event protocol.Event) { events <- event }}
			opts := protocol.OpenOptions{ID: "capri-id", Cwd: t.TempDir()}
			first, opened, err := driver.Open(ctx, opts, sink)
			if err != nil {
				t.Fatal(err)
			}
			opts.NativeID = opened.NativeID
			if _, _, err := driver.Open(ctx, opts, sink); !errors.Is(err, protocol.ErrSessionInUse) {
				t.Fatalf("duplicate native session: %v", err)
			}
			first.Close()
			if opened.NativeID != "same-native-id" || opened.Model != "alpha" {
				t.Fatal(opened)
			}
			driver.Env = append(driver.Env, "CAPRI_TEST_RPC_RESUME=1")
			opts.Model, opts.Effort = opened.Model, opened.Effort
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
			wantLevels := 1
			if kind == "agy" {
				wantLevels = 2
			}
			if firstModel.ModelID != "alpha" || len(firstModel.ReasoningEfforts) != wantLevels || firstModel.ReasoningEfforts[0] != "high" {
				t.Fatal(firstModel)
			}
			if kind == "codex" && (len(catalog.AvailableModels) != 1 || firstModel.SupportsImages == nil || *firstModel.SupportsImages) {
				t.Fatal(catalog)
			}
			if kind == "dsh" && (catalog.SupportsImages == nil || !*catalog.SupportsImages || len(catalog.AvailableModels) != 2 ||
				firstModel.SupportsImages == nil || !*firstModel.SupportsImages || firstModel.ContextWindow != 8192 ||
				len(catalog.AvailableModels[1].ReasoningEfforts) != 0) {
				t.Fatal("inactive model inherited the active model's capabilities", catalog)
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
