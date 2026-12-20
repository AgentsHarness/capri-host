package rpc_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/rpc"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// The installed app-server and ACP bridge both use the isolated fixture
// credentials. Only the model endpoint is simulated.
func controlDriver(t *testing.T, kind string, handler http.HandlerFunc) *rpc.Driver {
	t.Helper()
	driver, dir := nativeRPCDriver(t, kind)
	mock := httptest.NewServer(handler)
	t.Cleanup(mock.Close)
	config := "config.toml"
	if kind == "dsh" {
		config = "cordis.patch.yml"
	}
	path := filepath.Join(dir, config)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	local := strings.ReplaceAll(string(data), "http://127.0.0.1:1/v1", mock.URL+"/v1")
	if err := os.WriteFile(path, []byte(local), 0600); err != nil {
		t.Fatal(err)
	}
	return driver
}

func controlResponse(w http.ResponseWriter, n int32, text string) {
	w.Header().Set("Content-Type", "text/event-stream")
	fmt.Fprintf(w, `data: {"type":"response.output_item.added","item":{"id":"m%d","type":"message","role":"assistant","content":[]}}`+"\n\n", n)
	fmt.Fprintf(w, `data: {"type":"response.output_text.delta","delta":%q}`+"\n\n", text)
	fmt.Fprintf(w, `data: {"type":"response.output_item.done","item":{"id":"m%d","type":"message","role":"assistant","content":[{"type":"output_text","text":%q}]}}`+"\n\n", n, text)
	fmt.Fprintf(w, `data: {"type":"response.completed","response":{"id":"reply%d","usage":{"input_tokens":%d,"output_tokens":10,"total_tokens":%d,"input_tokens_details":{"cached_tokens":12},"output_tokens_details":{"reasoning_tokens":4}}}}`+"\n\n", n, n*100, n*100+10)
}

func (f *extensionFixture) waitCodexRead() {
	f.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		info := f.call("context/read", `{"action":"overview"}`).(map[string]any)
		state, _ := info["readState"].(map[string]any)
		if unread, ok := state["firstUnread"]; ok && unread == nil {
			return
		}
		if time.Now().After(deadline) {
			f.t.Fatalf("completed turn still unread: %v", state)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestNativeCodexReadOnlyApprovals(t *testing.T) {
	cwd := t.TempDir()
	var count atomic.Int32
	driver := controlDriver(t, "codex", func(writer http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		call := count.Add(1)
		var tool, args string
		switch call {
		case 1:
			tool = "exec_command"
			args = fmt.Sprintf(`{"cmd":"printf capri","sandbox_permissions":"with_additional_permissions","additional_permissions":{"file_system":{"write":[%q]}},"justification":"approve command"}`, cwd)
		case 2:
			if !strings.Contains(string(body), "rejected by user") {
				t.Error("Codex did not receive the command refusal")
			}
			tool = "request_permissions"
			args = fmt.Sprintf(`{"permissions":{"file_system":{"write":[%q]}},"reason":"approve directory"}`, cwd)
		case 3:
			if !strings.Contains(string(body), `\"write\":[\"`+cwd+`\"]`) || !strings.Contains(string(body), `\"scope\":\"turn\"`) {
				t.Error("Codex did not receive the turn-scoped grant")
			}
			controlResponse(writer, call, "finished")
			return
		default:
			t.Errorf("unexpected model call %d", call)
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		writer.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(writer, `data: {"type":"response.output_item.done","item":{"type":"function_call","name":%q,"call_id":"call_%d","arguments":%q}}`+"\n\n", tool, call, args)
		fmt.Fprintf(writer, `data: {"type":"response.completed","response":{"id":"resp_%d"}}`+"\n\n", call)
	})
	fixture := newExtensionFixture(t, driver, cwd)
	host, ctx, id := fixture.host, fixture.ctx, fixture.target.SessionID
	target := capri.RuntimeModesRequest{RuntimeID: "codex", SessionID: id}
	if _, err := host.RuntimeModes(ctx, target, &capri.ModePatch{Permission: "read-only"}); err != nil {
		t.Fatal(err)
	}
	events, unsubscribe := host.Subscribe()
	defer unsubscribe()
	if _, _, err := host.PromptWithOpts(ctx, id, []capri.ContentBlock{{"type": "text", "text": "test approvals"}}, capri.PromptOpts{}); err != nil {
		t.Fatal(err)
	}
	decisions := []struct{ reason, option string }{{"approve command", "decline"}, {"approve directory", "accept"}}
	for {
		select {
		case event := <-events:
			switch event["type"] {
			case "error":
				t.Fatal(event)
			case "client_request":
				pending := host.Snapshot().PendingRequests
				if len(decisions) == 0 || len(pending) != 1 || pending[0].RequestID != event["requestId"] || pending[0].InteractionKind != "permission" {
					t.Fatal("unexpected approval", event, pending)
				}
				card, decision := pending[0], decisions[0]
				details := fmt.Sprint(card.Params)
				if !strings.Contains(details, decision.reason) || !strings.Contains(details, "写入："+cwd) {
					t.Fatal("missing approval details", details)
				}
				if err := host.RespondInteraction(capri.ClientResponse{
					SessionID: id, RequestID: card.RequestID, ReceivedAt: card.ReceivedAt, InteractionKind: card.InteractionKind,
					Result: map[string]any{"outcome": "accepted", "optionId": decision.option},
				}); err != nil {
					t.Fatal(err)
				}
				decisions = decisions[1:]
			case "done":
				if len(decisions) != 0 || count.Load() != 3 || len(host.Snapshot().PendingRequests) != 0 {
					t.Fatal("missing or unsettled approvals", decisions)
				}
				fixture.waitCodexRead()
				return
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func TestNativeCodexPlanUsageAndCompaction(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	var count atomic.Int32
	blocked := make(chan struct{})
	driver := controlDriver(t, "codex", func(w http.ResponseWriter, r *http.Request) {
		product, _, _ := strings.Cut(r.UserAgent(), " ")
		version, ok := strings.CutPrefix(product, "codex-tui/")
		if !ok || version == "" || !strings.HasSuffix(r.UserAgent(), "(codex-tui; "+version+")") {
			t.Errorf("unexpected Codex User-Agent %q", r.UserAgent())
		}
		data, _ := io.ReadAll(r.Body)
		var body struct {
			Reasoning struct{ Effort string }
			Tools     []map[string]any
		}
		if json.Unmarshal(data, &body) != nil {
			t.Error("bad request")
		}
		n := count.Add(1)
		switch n {
		case 1:
			if !strings.Contains(string(data), "Plan Mode") || body.Reasoning.Effort != "high" {
				t.Errorf("missing Plan or selected effort %q", body.Reasoning.Effort)
			}
			controlResponse(w, n, "<proposed_plan>\nA plan.\n</proposed_plan>\n")
		case 2:
			if len(body.Tools) != 0 {
				t.Error("compact sent a normal prompt")
			}
			controlResponse(w, n, "Compact summary")
		case 3:
			if !strings.Contains(string(data), "Collaboration Mode: Default") || body.Reasoning.Effort != "high" {
				t.Error("did not switch back to native Default mode with the selected effort")
			}
			controlResponse(w, n, "Back to work.")
		case 4:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, `{"error":{"message":"fixture compact failed","type":"invalid_request_error"}}`)
		case 5:
			close(blocked)
			select {
			case <-r.Context().Done():
			case <-ctx.Done():
			}
		default:
			t.Error("unexpected model request", n)
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	cfg := runtime.Config{Dir: t.TempDir(), Preferred: "codex"}
	host := runtime.New(cfg, driver)
	defer func() { host.Shutdown() }()
	cwd := t.TempDir()
	id, err := host.CreateSession(ctx, capri.SessionConfig{RuntimeID: "codex", Cwd: cwd, RuntimeMode: &capri.ModePatch{Plan: new(true), Permission: "read-only"}})
	if err != nil {
		t.Fatal(err)
	}
	if warning, err := host.SetModel(ctx, id, "gpt-5.5", "high", 0); err != nil || warning != "" {
		t.Fatal(warning, err)
	}
	prompt := func(want string) {
		t.Helper()
		events, unsubscribe := host.Subscribe()
		defer unsubscribe()
		if _, _, err := host.PromptWithOpts(ctx, id, []capri.ContentBlock{{"type": "text", "text": "Respond once"}}, capri.PromptOpts{}); err != nil {
			t.Fatal(err)
		}
		var text string
		for {
			select {
			case event := <-events:
				switch event["type"] {
				case "chunk":
					text += event["text"].(string)
				case "error":
					t.Fatal(event)
				case "done":
					if strings.TrimSpace(text) != want {
						t.Fatalf("got %q, expected %q", text, want)
					}
					return
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	checkUsage := func(want int64, calls int64) {
		t.Helper()
		value, err := host.SessionUsage(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		usage := value.(capri.Usage)
		if usage.TotalTokens != want || usage.ModelCalls != calls || usage.CachedReadTokens != 12*calls || usage.ReasoningTokens != 4*calls {
			t.Fatalf("usage %+v, want %d across %d calls", usage, want, calls)
		}
	}
	prompt("A plan.")
	checkUsage(110, 1)
	if _, err := host.CompactSession(ctx, id, "ignored"); err == nil {
		t.Fatal("custom instructions silently discarded")
	}
	if _, err := host.CompactSession(ctx, id, ""); err != nil {
		t.Fatal(err)
	}
	checkUsage(320, 2)
	if state := host.SessionStateOf(id); state.Compacting || state.Context == nil || state.Context.Used == nil || *state.Context.Used <= 0 {
		t.Fatal(state)
	}
	target := capri.RuntimeModesRequest{RuntimeID: "codex", SessionID: id}
	checkPlan := func(expected bool, patch *capri.ModePatch) {
		t.Helper()
		modes, err := host.RuntimeModes(ctx, target, patch)
		if err != nil || modes.Plan == nil || *modes.Plan != expected || modes.Permission != "read-only" {
			t.Fatal(modes, err)
		}
	}
	details, err := host.SessionDetails(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	source := protocol.HistorySource{ID: id, Cwd: cwd, NativeID: details.(capri.Details).ConversationID}
	host.Shutdown()
	driver = &rpc.Driver{Kind: "codex", Bin: driver.Bin, Env: driver.Env}
	// A session created externally has no Host Plan override yet.
	peer, _, err := driver.Open(ctx, protocol.OpenOptions{ID: id, Cwd: cwd, NativeID: source.NativeID}, protocol.Sink{Emit: func(protocol.Event) {}})
	if err != nil {
		t.Fatal(err)
	}
	modes, err := peer.(protocol.ModeController).Modes(ctx, capri.ModePatch{})
	peer.Close()
	if err != nil || modes.Plan == nil || !*modes.Plan {
		t.Fatal("native Plan state lost on resume", modes, err)
	}
	host = runtime.New(cfg, driver)
	checkPlan(true, nil)
	checkPlan(false, &capri.ModePatch{Plan: new(false)})
	if _, err := host.CloseSession(ctx, id); err != nil {
		t.Fatal(err)
	}
	checkPlan(false, nil)
	prompt("Back to work.")
	checkUsage(630, 3)
	replay, err := driver.Replay(ctx, source)
	if err != nil {
		t.Fatal(err)
	}
	var total, calls int64
	for _, row := range replay {
		update := row["params"].(map[string]any)["update"].(map[string]any)
		if update["sessionUpdate"] != "usage_update" {
			continue
		}
		delta, ok := update["usage"].(protocol.UsageDelta)
		if !ok || update["modelId"] != "gpt-5.5" {
			t.Fatal("unexpected archived usage", update)
		}
		total += delta.TotalTokens
		calls += delta.ModelCalls
	}
	if total != 630 || calls != 3 {
		t.Fatalf("archived tokens %d in %d calls", total, calls)
	}
	if _, err := host.CompactSession(ctx, id, ""); err == nil || !strings.Contains(err.Error(), "fixture compact failed") {
		t.Fatal("missing native failure", err)
	}
	complete := make(chan error, 1)
	go func() { _, err := host.CompactSession(ctx, id, ""); complete <- err }()
	select {
	case <-blocked:
	case err := <-complete:
		t.Fatal("premature compaction result", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	host.CancelWithMeta(id, nil)
	select {
	case err := <-complete:
		if !errors.Is(err, protocol.ErrConflict) || host.SessionStateOf(id).Compacting {
			t.Fatal("cancellation not settled", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	checkUsage(630, 3)
}
