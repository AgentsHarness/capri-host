package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/rpc"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestDSHReadDeadlinesIncludeSessionLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		driver := &rpc.Driver{Kind: "dsh", Bin: filepath.Join(dir, "missing"), Env: []string{"DSH_HOME=" + dir}}
		manager := newTestManager(dir, driver)
		defer manager.Shutdown()
		const id = "saved"
		current := manager.newSession(Record{ID: id, Runtime: "dsh", Cwd: dir})
		manager.sessions[id] = current
		current.op.Lock()
		defer current.op.Unlock()

		if _, err := manager.RuntimeModels(t.Context(), "dsh", id); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("model read: %v", err)
		}
		action := protocol.Extension{Name: "terminal/read", Capability: capri.DSHTerminal}
		if _, err := manager.RunSessionExtension(t.Context(), capri.Target{SessionID: id}, "dsh", action, nil); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("terminal read: %v", err)
		}
		if manager.QueueStatus(id) == nil || current.op.TryLock() {
			t.Fatal("timed out reads disturbed the active operation")
		}
	})
}

func TestResumeModeWithoutOpeningPeer(t *testing.T) {
	for _, tt := range []struct{ runtime, permission, want string }{
		{"codex", "", "workspace-write"},
		{"codex", "read-only", "read-only"},
		{"codex", "danger-full-access", "danger-full-access"},
		{"dsh", "", ""},
	} {
		current := &session{driver: &rpc.Driver{Kind: tt.runtime}, record: Record{ID: "saved", Runtime: tt.runtime, Permission: tt.permission}}
		if tt.permission != "" {
			current.record.Plan = new(true)
		}
		res, err := current.ResumeSession(t.Context(), "saved", "")
		if err != nil || current.peer != nil {
			t.Fatalf("replay attached a peer or failed: %v", err)
		}
		mode, _ := res["modes"].(*capri.ModePatch)
		state := current.SessionStateOf("saved")
		if tt.want == "" {
			if mode != nil || state.RuntimeMode != nil {
				t.Fatal("unexpected permission for a native preset")
			}
			continue
		}
		for _, got := range []*capri.ModePatch{mode, state.RuntimeMode} {
			if got == nil || got.Permission != tt.want || tt.permission != "" && (got.Plan == nil || !*got.Plan) {
				t.Fatalf("saved mode %q returned %+v", tt.permission, got)
			}
		}
	}
}

// Run the installed CLIs against a loopback model, with neither the user's
// credentials nor their native sessions available to the child processes.
func TestNativeRPCSession(t *testing.T) {
	const png = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
	for _, kind := range []string{"codex", "dsh"} {
		t.Run(kind, func(t *testing.T) {
			key := "CAPRI_TEST_" + strings.ToUpper(kind) + "_BIN"
			bin := os.Getenv(key)
			if bin == "" {
				t.Skip("set " + key + " to the absolute CLI path")
			}
			if !filepath.IsAbs(bin) {
				t.Fatal("expected an absolute CLI path")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
			blocked, interrupted := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					return
				}
				n := calls.Add(1)
				switch n {
				case 1, 6:
					var req struct {
						Model     string
						Reasoning struct{ Effort string }
						Effort    string `json:"reasoning_effort"`
					}
					if err := json.Unmarshal(raw, &req); err != nil {
						t.Error(err)
					}
					if kind == "codex" {
						if !bytes.Contains(raw, []byte(`"image_url":"data:image/png;base64,`+png+`"`)) {
							t.Errorf("missing PNG in Codex request %d", n)
						}
						if req.Model != "gpt-5.5" || req.Reasoning.Effort != "high" {
							t.Errorf("unexpected Codex model or effort: %+v", req)
						}
					} else {
						// DSH may re-encode the input PNG as WebP.
						if !bytes.Contains(raw, []byte(`"url":"data:image/`)) || !bytes.Contains(raw, []byte(";base64,")) {
							t.Error("missing image data in DSH model input")
						}
						if req.Model != "beta" || req.Effort != "high" {
							t.Errorf("unexpected DSH model or effort: %+v", req)
						}
					}
					if n == 6 && (!bytes.Contains(raw, []byte("capri-first-turn")) || !bytes.Contains(raw, []byte("capri-first-reply")) || !bytes.Contains(raw, []byte("capri-resumed"))) {
						t.Error("resumed model input lost native history")
					}
				case 2:
					if !bytes.Contains(raw, []byte("call_capri")) {
						t.Error("missing tool response")
					}
				case 3:
					if !bytes.Contains(raw, []byte("capri-tool-output")) {
						t.Error("missing controlled command output")
					}
				case 4:
					if !bytes.Contains(raw, []byte("capri-tool-failure")) {
						t.Error("missing failed command output")
					}
				case 5:
					if !bytes.Contains(raw, []byte("fixture file.txt")) {
						t.Error("missing file change")
					}
				case 7:
					close(blocked)
					select {
					case <-r.Context().Done():
						close(interrupted)
					case <-ctx.Done():
					}
					return
				default:
					t.Errorf("unexpected model request %d", n)
					http.Error(w, "unexpected", 400)
					return
				}
				writeRPCStream(w, kind, n)
			}))
			defer model.Close()
			defer cancel()
			dir, cwd := isolatedRPC(t, model.URL), t.TempDir()
			cfg := Config{Dir: t.TempDir(), Preferred: kind}
			newDriver := func() *rpc.Driver {
				return &rpc.Driver{
					Kind: kind, Bin: filepath.Join(dir, "cli"),
					// The Host reads archives directly, outside the CLI wrapper.
					Env: []string{"CODEX_HOME=" + dir, "DSH_HOME=" + dir, "RPC_HOME=" + dir, "RPC_BIN=" + bin, "RPC_BIN_DIR=" + filepath.Dir(bin)},
				}
			}
			newHost := func() *Manager { return New(cfg, newDriver()) }
			host := newHost()
			defer host.Shutdown()
			id := createForTest(t, host, kind, cwd)
			catalog, err := host.RuntimeModels(ctx, kind, id)
			if err != nil || len(catalog.AvailableModels) < 2 {
				t.Fatal(catalog, err)
			}
			selection, deny := "gpt-5.5", "decline"
			blocks := []capri.ContentBlock{
				{"type": "text", "text": "capri-first-turn"},
				{"type": "image", "mimeType": "image/png", "data": png},
			}
			if kind == "dsh" {
				selection, deny = `["capri-test","beta"]`, "reject-once"
				if catalog.CurrentModelID != `["capri-test","alpha"]` || host.CheckInput(ctx, id, blocks) == nil {
					t.Fatal("expected the text-only default before switching models", catalog)
				}
				if catalog.SupportsImages == nil || !*catalog.SupportsImages {
					t.Fatal("image handshake failed")
				}
				if _, err := host.SetModel(ctx, id, selection, "", 0); err != nil {
					t.Fatal(err)
				}
			} else if !slices.ContainsFunc(catalog.AvailableModels, func(m capri.CatalogModel) bool {
				return m.ModelID == selection && m.SupportsImages != nil && *m.SupportsImages
			}) {
				t.Fatal("Codex model did not advertise image input", selection)
			}
			if warning, err := host.SetModel(ctx, id, selection, "high", 0); warning != "" || err != nil {
				t.Fatal(warning, err)
			}
			events, unsubscribe := host.Subscribe()
			defer unsubscribe()
			await := func(want string) capri.Event {
				t.Helper()
				for {
					select {
					case e, open := <-events:
						if kind == "dsh" && (e["type"] == "task_backgrounded" || e["type"] == "task_completed") {
							t.Fatal("foreground tool produced a task", e)
						}
						if !open || e["type"] == "error" || e["type"] == "done" && want != "done" {
							t.Fatal("waiting for", want, e)
						}
						if e["type"] == want {
							return e
						}
					case <-ctx.Done():
						t.Fatal("waiting for", want, ctx.Err())
					}
				}
			}
			if _, _, err := host.PromptWithOpts(ctx, id, blocks, capri.PromptOpts{}); err != nil {
				t.Fatal(err)
			}
			var live []map[string]any
			tool := func(key string) map[string]any {
				t.Helper()
				event := "tool_call"
				if key == "toolCallUpdate" {
					event = "tool_call_update"
				}
				row := await(event)[key].(map[string]any)
				live = append(live, row)
				return row
			}
			call := tool("toolCall")
			ask := await("client_request")
			if ask["interactionKind"] != "permission" || !strings.Contains(fmt.Sprint(ask["params"]), "printf capri") {
				t.Fatal("missing command in approval", ask)
			}
			pending := host.Snapshot().PendingRequests
			if len(pending) != 1 || pending[0].RequestID != ask["requestId"] || pending[0].ReceivedAt != ask["receivedAt"] || !strings.Contains(fmt.Sprint(pending[0].Params), "printf capri") {
				t.Fatal("approval missing from reconnect snapshot", pending)
			}
			if err := host.RespondInteraction(capri.ClientResponse{
				SessionID: id, RequestID: pending[0].RequestID, ReceivedAt: pending[0].ReceivedAt,
				InteractionKind: pending[0].InteractionKind,
				Result:          map[string]any{"outcome": "accepted", "optionId": deny},
			}); err != nil {
				t.Fatal(err)
			}
			update := tool("toolCallUpdate")
			if update["toolCallId"] != call["toolCallId"] || update["status"] != "failed" {
				t.Fatal("expected rejected tool", update)
			}
			call = tool("toolCall")
			update = tool("toolCallUpdate")
			if update["toolCallId"] != call["toolCallId"] || update["status"] != "completed" || !strings.Contains(fmt.Sprint(update), "capri-tool-output") {
				t.Fatal("controlled command failed", update)
			}
			call = tool("toolCall")
			update = tool("toolCallUpdate")
			if update["toolCallId"] != call["toolCallId"] || update["status"] != "failed" || !strings.Contains(fmt.Sprint(update), "capri-tool-failure") {
				t.Errorf("nonzero exit did not fail the tool: %v", update)
			}
			call = tool("toolCall")
			update = tool("toolCallUpdate")
			if update["toolCallId"] != call["toolCallId"] || update["status"] != "completed" || !strings.Contains(fmt.Sprint(call), "fixture file.txt") {
				t.Errorf("missing file change: %v %v", call, update)
			}
			if await("chunk")["text"] != "capri-first-reply" || await("done")["stopReason"] != "end_turn" {
				t.Fatal("first turn failed")
			}
			host.Shutdown()
			host = newHost()
			defer host.Shutdown()
			events, unsubscribe = host.Subscribe()
			defer unsubscribe()
			page, err := host.SessionUpdates(ctx, id, cwd)
			if err != nil || len(page.PromptPreviews) != 1 || page.PromptPreviews[0] != "capri-first-turn" {
				t.Fatal(page.PromptPreviews, err)
			}
			if len(host.Snapshot().PendingRequests) != 0 {
				t.Fatal("settled approval returned after restart")
			}
			history := func(page capri.UpdatesPage) []map[string]any {
				var tools []map[string]any
				for _, row := range page.Updates {
					update := row.(map[string]any)["params"].(map[string]any)["update"].(map[string]any)
					if update["toolCallId"] != nil {
						tools = append(tools, update)
					}
				}
				return tools
			}
			want, _ := json.Marshal(live)
			got, _ := json.Marshal(history(page))
			if !bytes.Equal(want, got) {
				t.Fatalf("replay differs from live tools: %s vs %s", got, want)
			}
			lite, err := host.SessionUpdates(ctx, id, cwd, capri.SessionUpdatesOpts{Detail: capri.DetailLite})
			cards := history(lite)
			if err != nil || len(cards) != 4 {
				t.Fatal("unexpected lite cards", cards, err)
			}
			for i, card := range cards[:3] {
				input, _ := card["rawInput"].(map[string]any)
				out, _ := card["rawOutput"].(map[string]any)
				if card["kind"] != "execute" || card["toolFormat"] != "command.v1" || card["runtimeId"] != kind || input["command"] == nil || card["content"] != nil {
					t.Errorf("missing command metadata on lite card: %v", card)
				}
				if kind == "dsh" && input["description"] != "Print a local fixture" {
					t.Errorf("lost Harness command description on lite card: %v", card)
				}
				if i == 0 && out["declined"] != true || i == 1 && kind == "codex" && (out["exitCode"] != float64(0) || out["durationMs"] == nil) || i == 2 && out["exitCode"] != float64(7) {
					t.Errorf("lost command result on lite card: %v", card)
				}
			}
			if kind == "codex" && (cards[3]["toolFormat"] != "patch.v1" || !bytes.Contains(got, []byte("+++ ")) || !bytes.Contains(got, []byte("+created line"))) {
				t.Error("missing replayable patch")
			}
			if kind == "dsh" && (cards[3]["toolFormat"] != "dsh.file.v1" || cards[3]["kind"] != "write" || !bytes.Contains(got, []byte("Created file"))) {
				t.Error("missing DSH file result")
			}
			sendForTest(t, host, id, "capri-resumed")
			if await("chunk")["text"] != "capri-next-reply" || await("done")["stopReason"] != "end_turn" {
				t.Fatal("resume failed")
			}
			sendForTest(t, host, id, "capri-block")
			select {
			case <-blocked:
			case <-ctx.Done():
				t.Fatal("missing model request on cancellation turn")
			}
			target := capri.RuntimeModesRequest{RuntimeID: kind, SessionID: id}
			if _, err := host.RuntimeModes(ctx, target, &capri.ModePatch{Permission: "auto", Plan: new(true)}); !errors.Is(err, protocol.ErrBusy) {
				t.Fatal("live permission change also accepted a plan patch", err)
			}
			if kind == "codex" {
				if _, err := host.RuntimeModes(ctx, target, &capri.ModePatch{Permission: "read-only"}); !errors.Is(err, protocol.ErrBusy) {
					t.Fatal("live sandbox change", err)
				}
			}
			modes, err := host.RuntimeModes(ctx, target, nil)
			if err != nil || modes.Permission != "workspace-write" {
				t.Fatal(modes, err)
			}
			for _, option := range modes.Options {
				want := kind == "dsh" || option.Value == "auto" || option.Value == "workspace-write"
				if option.DuringTurn != want {
					t.Fatal("unexpected live permission option", option)
				}
			}
			for _, permission := range []string{"auto", "workspace-write"} {
				modes, err = host.RuntimeModes(ctx, target, &capri.ModePatch{Permission: permission})
				if err != nil || modes.Permission != permission || !host.SessionStateOf(id).Busy {
					t.Fatal("live permission switch", permission, modes, err)
				}
			}
			var reader *Manager
			var thread string
			if kind == "codex" {
				reader = New(Config{Dir: t.TempDir(), Preferred: kind}, newDriver())
				defer reader.Shutdown()
				thread = checkExternalWriter(t, ctx, reader)
				if !host.SessionStateOf(id).Busy {
					t.Fatal("reading the archive interrupted the original writer")
				}
			}
			host.CancelWithMeta(id, nil)
			if await("done")["stopReason"] != "cancelled" || host.SessionStateOf(id).Busy {
				t.Fatal("failed to cancel the active request")
			}
			select {
			case <-interrupted:
			case <-ctx.Done():
				t.Fatal("native model request remained active after cancellation")
			}
			if reader != nil {
				host.Shutdown()
				if _, err := reader.RuntimeModels(ctx, kind, thread); err != nil {
					t.Fatal("could not reattach after the original writer exited", err)
				}
			}
		})
	}
}

func checkExternalWriter(t *testing.T, ctx context.Context, reader *Manager) string {
	t.Helper()
	reader.refreshArchives(ctx)
	rows := reader.list("")
	if len(rows) != 1 {
		t.Fatalf("expected one native thread, got %d", len(rows))
	}
	thread := rows[0].SessionID
	page, err := reader.SessionUpdates(ctx, thread, rows[0].Cwd, capri.SessionUpdatesOpts{Detail: capri.DetailLite})
	if err != nil || len(page.Updates) == 0 {
		t.Fatal("missing read-only history", err)
	}
	tail := page.Updates[len(page.Updates)-1].(map[string]any)["params"].(map[string]any)["update"].(map[string]any)
	if tail["stop_reason"] != "incomplete" {
		t.Fatal("unexpected external turn outcome", tail["stop_reason"])
	}
	if _, err := reader.RuntimeModels(ctx, "codex", thread); !errors.Is(err, protocol.ErrSessionInUse) {
		t.Fatal("reading models should report a writer conflict", err)
	}
	_, err = reader.RuntimeModes(ctx, capri.RuntimeModesRequest{RuntimeID: "codex", SessionID: thread}, nil)
	if !errors.Is(err, protocol.ErrSessionInUse) {
		t.Fatal("reading permissions should report the same writer conflict", err)
	}
	return thread
}

func isolatedRPC(t *testing.T, url string) string {
	t.Helper()
	dir := t.TempDir()
	write := func(path, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, path), []byte(content), 0700); err != nil {
			t.Fatal(err)
		}
	}
	write("cli", `#!/bin/sh
cd "$RPC_HOME" || exit 1
exec /usr/bin/env -i PATH="$RPC_BIN_DIR:/usr/bin:/bin" HOME="$RPC_HOME" CODEX_HOME="$RPC_HOME" DSH_HOME="$RPC_HOME" LOCAL_API_KEY=test DO_NOT_TRACK=1 HTTP_PROXY=http://127.0.0.1:1 HTTPS_PROXY=http://127.0.0.1:1 NO_PROXY=127.0.0.1 "$RPC_BIN" "$@"
`)
	write("config.toml", fmt.Sprintf(`model = "gpt-5.4"
model_provider = "localtest"
check_for_update_on_startup = false
[model_providers.localtest]
name = "Local Test"
base_url = "%s/v1"
wire_api = "responses"
env_key = "LOCAL_API_KEY"
request_max_retries = 0
stream_max_retries = 0
[analytics]
enabled = false
`, url))
	write("cordis.patch.yml", fmt.Sprintf(`- id: llm-pi-ai
  config:
    providers:
      capri-test:
        apiKeyEnv: LOCAL_API_KEY
        api: openai-completions
        baseURL: %s/v1
        models:
          - id: alpha
            input: [text]
          - id: beta
            input: [text, image]
            reasoningEfforts: {low: low, high: high}
- id: acp
  config: {provider: deepseek-official, model: deepseek-v4-flash}
- id: agent-default-model
  config: {provider: capri-test, model: alpha}
- id: llm-deepseek
  disabled: true
- id: llm-deepseek-account
  disabled: true
- id: session-telemetry-otel
  disabled: true
`, url))
	return dir
}

func writeRPCStream(w http.ResponseWriter, kind string, n int32) {
	w.Header().Set("Content-Type", "text/event-stream")
	text := "capri-first-reply"
	if n == 6 {
		text = "capri-next-reply"
	}
	if n == 4 && kind == "codex" {
		fmt.Fprint(w, `data: {"type":"response.output_item.done","item":{"type":"custom_tool_call","name":"apply_patch","call_id":"call_capri4","input":"*** Begin Patch\n*** Add File: fixture file.txt\n+created line\n*** End Patch"}}`+"\n\n")
	} else if n <= 4 {
		// Reject elevated access, then run a harmless command under the
		// runtime's normal policy. The full output only occurs after execution.
		tool, key := "exec_command", "cmd"
		args := map[string]string{"sandbox_permissions": "require_escalated", "justification": "Test denial"}
		if kind == "dsh" {
			tool, key = "bash", "command"
			args["sandbox_permissions"] = "danger-full-access"
			args["description"] = "Print a local fixture"
		}
		args[key] = "printf capri"
		if n >= 2 {
			delete(args, "sandbox_permissions")
			delete(args, "justification")
			args[key] = "printf '%s%s' capri-tool- output"
		}
		if n == 3 {
			args[key] = "printf '%s%s' capri-tool- failure >&2; exit 7"
		}
		if n == 4 {
			tool = "write"
			args = map[string]string{"file_path": "fixture file.txt", "content": "created line"}
		}
		encoded, _ := json.Marshal(args)
		if kind == "dsh" {
			fmt.Fprintf(w, `data: {"choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_capri%d","type":"function","function":{"name":%q,"arguments":%q}}]}}]}`+"\n\n", n, tool, encoded)
			fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`+"\n\ndata: [DONE]\n\n")
		} else {
			fmt.Fprintf(w, `data: {"type":"response.output_item.done","item":{"type":"function_call","name":%q,"call_id":"call_capri%d","arguments":%q}}`+"\n\n", tool, n, encoded)
		}
	} else if kind == "dsh" {
		fmt.Fprintf(w, `data: {"choices":[{"index":0,"delta":{"role":"assistant","content":%q}}]}`+"\n\n", text)
		fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
	} else {
		fmt.Fprintf(w, `data: {"type":"response.output_item.added","item":{"id":"msg_%d","type":"message","role":"assistant","content":[]}}`+"\n\n", n)
		fmt.Fprintf(w, `data: {"type":"response.output_text.delta","delta":%q}`+"\n\n", text)
		fmt.Fprintf(w, `data: {"type":"response.output_item.done","item":{"id":"msg_%d","type":"message","role":"assistant","content":[{"type":"output_text","text":%q}]}}`+"\n\n", n, text)
	}
	if kind == "codex" {
		fmt.Fprintf(w, `data: {"type":"response.completed","response":{"id":"resp_%d"}}`+"\n\n", n)
	}
}
