package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestGrokProcessFeatureChoices(t *testing.T) {
	dir := t.TempDir()
	b := NewBridge(GrokConfig{GrokHome: dir, SpawnEnv: []string{"GROK_ACTIVE_AGENT_MESSAGES=false", "GROK_HUNK_TRACKER=off"}})
	if !slices.Equal(b.agentProcessEnv(), b.cfg.SpawnEnv) || b.hunkTrackerMode() != "off" {
		t.Fatal("overrode process config")
	}
	t.Setenv("GROK_HUNK_TRACKER", "")
	config := []byte("[features]\nactive_agent_messages=false\n[ui]\nhunk_tracker_mode='all_dirty'\n")
	if err := os.WriteFile(filepath.Join(dir, "config.toml"), config, 0600); err != nil {
		t.Fatal(err)
	}
	b = NewBridge(GrokConfig{GrokHome: dir})
	if slices.Contains(b.agentProcessEnv(), "GROK_ACTIVE_AGENT_MESSAGES=true") || b.hunkTrackerMode() != "all_dirty" {
		t.Fatal("overrode native choices")
	}
}

func TestGrokMessageTargetLifetime(t *testing.T) {
	b := NewBridge(GrokConfig{Bin: "missing"})
	b.sessions["parent"] = &SessionState{}
	emit := func(kind, owner, attempt string, replay bool) map[string]any {
		row := map[string]any{"parent_session_id": owner, "subagent_id": "id", "child_session_id": "child", "attempt_id": attempt, "agentAddress": "private-" + attempt}
		out := b.subagentTargetUpdate("parent", kind, row, !replay)
		if out["agentAddress"] != nil {
			t.Fatal("exposed native address")
		}
		return out
	}
	emit("subagent_spawned", "other", "foreign", false)
	emit("subagent_spawned", "parent", "history", true)
	if _, ok := b.subagentTarget("parent", "id"); ok {
		t.Fatal("accepted replayed or foreign capability")
	}
	if row := emit("subagent_spawned", "parent", "latest", false); row["canMessage"] != true {
		t.Fatal(row)
	}
	emit("subagent_finished", "parent", "previous", false)
	if target, ok := b.subagentTarget("parent", "id"); !ok || target.address != "private-latest" {
		t.Fatal(target)
	}
	emit("subagent_finished", "parent", "latest", false)
	if _, ok := b.subagentTarget("parent", "id"); ok {
		t.Fatal("retained closed target")
	}
}

// The local model starts a real Grok child and blocks its first turn. The
// parent finishes, queues a message by public ID, and the child receives it.
func TestGrokNativeSubagentDelivery(t *testing.T) {
	if os.Getenv("CAPRI_TEST_GROK_BIN") == "" {
		t.Skip("set CAPRI_TEST_GROK_BIN to run the isolated native test")
	}
	dir := t.TempDir()
	cwd := filepath.Join(dir, "repo")
	for _, path := range []string{cwd, filepath.Join(dir, ".grok")} {
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	child := make(chan struct{})
	ready := sync.OnceFunc(func() { close(child) })
	unblock := make(chan struct{})
	release := sync.OnceFunc(func() { close(unblock) })
	delivered := make(chan struct{})
	seen := sync.OnceFunc(func() { close(delivered) })
	var called atomic.Bool
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Role    string
				Content any
			}
			Tools []json.RawMessage
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Messages) == 0 {
			http.NotFound(w, r)
			return
		}
		last := req.Messages[len(req.Messages)-1]
		text := fmt.Sprint(last.Content)
		delta := map[string]any{"role": "assistant", "content": "done"}
		reason := "stop"
		if last.Role == "user" && len(req.Tools) > 0 {
			switch {
			case strings.Contains(text, "parent-fixture") && !called.Swap(true):
				fn := map[string]any{"name": "spawn_subagent", "arguments": `{"description":"child fixture","prompt":"child-fixture","subagent_type":"general-purpose","background":true}`}
				delta = map[string]any{"role": "assistant", "tool_calls": []any{map[string]any{"index": 0, "id": "spawn_one", "type": "function", "function": fn}}}
				reason = "tool_calls"
			case strings.Contains(text, "queued-fixture"):
				seen()
			case strings.Contains(text, "child-fixture"):
				ready()
				select {
				case <-unblock:
				case <-ctx.Done():
					return
				}
			}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		body, _ := json.Marshal(delta)
		fmt.Fprintf(w, `data: {"id":"fixture","object":"chat.completion.chunk","created":1700000000,"model":"offline","choices":[{"index":0,"delta":%s,"finish_reason":null}]}`+"\n\n", body)
		fmt.Fprintf(w, `data: {"id":"fixture","object":"chat.completion.chunk","created":1700000000,"model":"offline","choices":[{"index":0,"delta":{},"finish_reason":%q}]}`+"\n\ndata: [DONE]\n\n", reason)
	}))
	defer model.Close()
	b := NewBridge(nativeGrokConfig(t, dir, model.URL))
	defer b.Shutdown()
	defer release()
	id, err := b.CreateSession(ctx, SessionConfig{Cwd: cwd})
	if err != nil {
		t.Fatal(err)
	}
	events, unsubscribe := b.Subscribe()
	defer unsubscribe()
	done := make(chan error, 1)
	go func() {
		_, _, err := b.PromptWithOpts(ctx, id, []ContentBlock{{"type": "text", "text": "parent-fixture"}}, PromptOpts{})
		done <- err
	}()
	sawTarget := false
promptLoop:
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			break promptLoop
		case event := <-events:
			switch event["type"] {
			case "subagent_spawned":
				update := event["update"].(map[string]any)
				if update["agentAddress"] != nil || update["canMessage"] != true {
					t.Fatal("missing scoped target", update)
				}
				sawTarget = true
			case "client_request":
				params := event["params"].(map[string]any)
				if params["sessionId"] != id || !strings.Contains(fmt.Sprint(params["toolCall"]), "child-fixture") {
					t.Fatal("unexpected permission", params["toolCall"])
				}
				if err := b.RespondInteraction(capri.ClientResponse{RequestID: event["requestId"].(string), SessionID: id, InteractionKind: event["interactionKind"].(string), ReceivedAt: event["receivedAt"].(int64), Result: map[string]any{"outcome": "accepted", "optionId": "allow-once"}}); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if !sawTarget {
		t.Fatal("missing live spawn")
	}
	select {
	case <-child:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	src := protocol.HistorySource{ID: id, NativeID: id, Cwd: cwd}
	b.subagentTargetUpdate(id, "subagent_spawned", map[string]any{
		"subagentId": "stale", "childSessionId": "gone", "agentAddress": "expired",
	}, true)
	b.refreshSubagentTargets(ctx)
	if _, ok := b.subagentTarget(id, "stale"); ok {
		t.Fatal("retained a target missing from the running registry")
	}
	rows, err := b.ActivitySubagents(ctx, src)
	if err != nil || len(rows.Items) != 1 || rows.Items[0].CanMessage == nil || !*rows.Items[0].CanMessage {
		t.Fatal(rows, err)
	}
	message := capri.SubagentMessagePayload{AgentAddress: rows.Items[0].SubagentID, Queue: true, Content: []any{map[string]any{"type": "text", "text": "queued-fixture"}}}
	if _, err := b.MessageActivitySubagent(ctx, protocol.HistorySource{ID: "other"}, message); !errors.Is(err, protocol.ErrNotFound) {
		t.Fatal("foreign target", err)
	}
	receipt, err := b.MessageActivitySubagent(ctx, src, message)
	if err != nil || receipt["messageId"] == nil {
		t.Fatal(receipt, err)
	}
	release()
	select {
	case <-delivered:
	case <-ctx.Done():
		t.Fatal("missing child follow-up", ctx.Err())
	}
	for {
		select {
		case event := <-events:
			if event["type"] != "subagent_finished" || event["sessionId"] != id {
				continue
			}
			update := event["update"].(map[string]any)
			if fieldText(update, "subagent_id", "subagentId") != rows.Items[0].SubagentID || update["status"] != "completed" || update["output"] != "done" {
				t.Fatal("unexpected child result", update)
			}
			return
		case <-ctx.Done():
			t.Fatal("missing child result", ctx.Err())
		}
	}
}
