package server

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/acp"
	"github.com/AgentsHarness/capri-host/internal/adapters/grok"
	"github.com/AgentsHarness/capri-host/internal/config"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func writeGrokSummary(t *testing.T, home, cwd, id string) string {
	t.Helper()
	dir := filepath.Join(home, "sessions", acp.EncodeCwdDirname(cwd), id)
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(map[string]any{
		"info":            map[string]any{"id": id, "cwd": cwd},
		"session_summary": "native " + id, "updated_at": "2026-01-01T00:00:00Z",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "summary.json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestGrokColdStartAndNativeLists(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv(ACPHostFakeAgentEnv, "1")
	recorded := filepath.Join(home, "requests.jsonl")
	t.Setenv(ACPHostFakeAgentRecordRequests, recorded)
	cfg := config.Config{GrokBin: os.Args[0], ResidentCap: -1, UsageLedger: "off", AgentEnvVars: map[string]string{"GROK_HOME": home}}
	d := grok.New(cfg, acp.NewEventBus())
	t.Cleanup(d.Shutdown)
	// With both periodic workers disabled, startup returns synchronously.
	d.RunBackground(t.Context())
	s := New(cfg, testAgent(d.Bridge))
	if getStatus(t, s)["ready"] != true || readSSEHello(t, s)["ready"] != true {
		t.Fatal("cold driver unavailable")
	}
	for _, id := range []string{"a", "b"} {
		dir := writeGrokSummary(t, home, "/ws", id)
		update := liteDetailLine(t, id, 0, 1000, map[string]any{
			"sessionUpdate": "user_message_chunk", "content": map[string]any{"type": "text", "text": "history"},
		})
		if err := os.WriteFile(filepath.Join(dir, "updates.jsonl"), []byte(update+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	post := func(path, body string) map[string]any {
		t.Helper()
		rec := postJSON(t, s, path, body)
		if rec.Code != 200 {
			t.Fatalf("%s: %d %s", path, rec.Code, rec.Body.String())
		}
		return decodeBody(t, rec)
	}
	first := post("/api/sessions", `{"cwd":"/ws","meta":{"x.ai/limit":1}}`)
	cursor, _ := first["nextCursor"].(string)
	if cursor == "" || first["meta"] == nil || len(first["sessions"].([]any)) != 1 {
		t.Fatalf("first page %v", first)
	}
	next := post("/api/sessions", `{"cursor":"`+cursor+`"}`)
	if next["nextCursor"] != nil || next["sessions"].([]any)[0].(map[string]any)["sessionId"] != "b" {
		t.Fatalf("next page %v", next)
	}
	for path, body := range map[string]string{
		"/api/session-summaries/workspace-list":        `{}`,
		"/api/session-summaries/workspace-list-recent": `{"limit":10}`,
		capri.GrokSessionSummariesSessionListPath:      `{"workspaceDirectory":"/ws"}`,
		capri.GrokSessionsListPath:                     `{}`,
	} {
		raw, _ := json.Marshal(post(path, body)["result"])
		if !strings.Contains(string(raw), "native a") {
			t.Fatalf("%s: %s", path, raw)
		}
	}
	target := `{"sessionId":"a","cwd":"/ws"}`
	history, _ := json.Marshal(post("/api/session-updates", target))
	if !strings.Contains(string(history), "history") {
		t.Fatalf("local history: %s", history)
	}
	post(capri.GrokModeSetPath, `{"modeId":"auto"}`)
	if snap := d.Snapshot(); snap.AgentStartedAt != 0 || snap.BootError != "" || len(d.AgentProcesses()) != 0 {
		t.Fatal("startup, history or preference sync spawned an agent")
	}
	post("/api/session-load", target)
	if len(d.AgentProcesses()) != 1 {
		t.Fatal("load should start Grok")
	}
	load := findRequest(t, readRecordedRequests(t, recorded), "session/load")
	meta := load["params"].(map[string]any)["_meta"].(map[string]any)
	if meta["autoMode"] != true {
		t.Fatalf("missing cold permission seed: %v", meta)
	}
}
