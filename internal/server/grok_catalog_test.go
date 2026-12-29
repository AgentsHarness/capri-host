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
	"github.com/AgentsHarness/capri-host/internal/runtime"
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
	cfg := config.Config{GrokBin: os.Args[0], ResidentCap: -1, AgentEnvVars: map[string]string{"GROK_HOME": home}}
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
	post(capri.RuntimeModesPath, `{"runtimeId":"grok"}`)
	if snap := d.Snapshot(); snap.AgentStartedAt != 0 || snap.BootError != "" || len(d.AgentProcesses()) != 0 {
		t.Fatal("startup, history or preference sync spawned an agent")
	}
	resumed := post("/api/session-resume", target)
	if result, _ := resumed["result"].(map[string]any); result["deferred"] != true {
		t.Fatalf("cold resume should defer spawn: %v", resumed)
	}
}

func grokCatalogServer(t *testing.T) (*Server, *grok.Driver, string, string) {
	t.Helper()
	home := t.TempDir()
	t.Setenv(config.HomeEnv, filepath.Join(home, ".capri-host"))
	t.Setenv("HOME", home)
	t.Setenv(ACPHostFakeAgentEnv, "1")
	recorded := filepath.Join(home, "requests.jsonl")
	t.Setenv(ACPHostFakeAgentRecordRequests, recorded)
	bus := acp.NewEventBus()
	cfg := config.Config{GrokBin: os.Args[0], ResidentCap: -1, AgentEnvVars: map[string]string{"GROK_HOME": home}}
	d := grok.New(cfg, bus)
	host := runtime.New(runtime.Config{Dir: home, Bus: bus, Preferred: "grok"}, d, &sharedCatalogDriver{id: "other"})
	t.Cleanup(host.Shutdown)
	return New(cfg, host), d, home, recorded
}

func TestGrokSearchFromHandshakeToNativeIndex(t *testing.T) {
	t.Setenv("CAPRI_FIXTURE_CATALOG_RESPONSES", `{"_x.ai/session/search":{"bootstrapping":true,"results":[
		{"sessionId":"search-hit","cwd":"/tmp","summary":"Indexed conversation","snippet":"Matched search text","updatedAt":"2026-01-01T00:00:00Z"}
	]}}`)
	s, _, _, recorded := grokCatalogServer(t)
	hello := readSSEHello(t, s)
	var advertised bool
	for _, item := range hello["runtimes"].([]any) {
		info := item.(map[string]any)
		if info["id"] == "grok" {
			advertised = info["capabilities"].(map[string]any)[capri.NativeHistorySearch] == true
		}
	}
	if !advertised {
		t.Fatal("Grok search missing from hello", hello["runtimes"])
	}
	rec := postJSON(t, s, capri.NativeSearchPath, `{"runtimeId":"grok","query":"search text","limit":7}`)
	var response capri.NativeSearchResponse
	if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &response) != nil || !response.OK || !response.Bootstrapping || len(response.Result) != 1 {
		t.Fatal(rec.Code, rec.Body)
	}
	hit := response.Result[0]
	if hit.RuntimeID != "grok" || hit.SessionID != "search-hit" || hit.Snippet != "Matched search text" {
		t.Fatal(hit)
	}
	req := findRequest(t, readRecordedRequests(t, recorded), "_x.ai/session/search")
	params := req["params"].(map[string]any)
	if params["query"] != "search text" || params["limit"] != 7.0 || params["includeContent"] != true {
		t.Fatal(params)
	}
}

func TestGrokDirectDeleteViaArchiveRoute(t *testing.T) {
	s, _, home, recorded := grokCatalogServer(t)
	id := createActiveSessionIn(t, s, home, "grok")
	rec := postJSON(t, s, capri.ChangeArchivePath, `{"runtimeId":"grok","sessionId":"`+id+`","cwd":"`+home+`","action":"deleteDirect"}`)
	if rec.Code != 200 {
		t.Fatalf("deleteDirect status = %d, body = %s", rec.Code, rec.Body.String())
	}
	req := findRequest(t, readRecordedRequests(t, recorded), "_x.ai/session/delete")
	params, _ := req["params"].(map[string]any)
	if params["sessionId"] != id || params["cwd"] != home {
		t.Fatalf("session/delete params = %v, want sessionId=%s", params, id)
	}
}

func TestGrokDirectDeleteChecksVisibleOwner(t *testing.T) {
	s, d, home, recorded := grokCatalogServer(t)
	id := createActiveSessionIn(t, s, home, "grok")
	other := createActiveSessionIn(t, s, home, "other")
	writeGrokSummary(t, home, home, other)
	writeGrokSummary(t, home, home, "offline")
	writeGrokSummary(t, home, home, "duplicate")
	writeGrokSummary(t, home, "/elsewhere", "duplicate")
	change := func(sid, cwd, action string, success bool) {
		t.Helper()
		body, _ := json.Marshal(capri.ArchiveChange{RuntimeID: "grok", SessionID: sid, Cwd: cwd, Action: action})
		rec := postJSON(t, s, capri.ChangeArchivePath, string(body))
		if (rec.Code == 200) != success {
			t.Fatalf("%s: %d %s", body, rec.Code, rec.Body.String())
		}
	}
	change(id, "/elsewhere", capri.DeleteVisibleSession, false)
	if !d.HasSession(id) {
		t.Fatal("wrong workspace removed live session")
	}
	change(id, home, capri.ArchiveSession, true)
	writeGrokSummary(t, home, home, id)
	for _, sid := range []string{id, other, "unknown", "duplicate"} {
		change(sid, home, capri.DeleteVisibleSession, false)
	}
	change("offline", "/elsewhere", capri.DeleteVisibleSession, false)
	for _, req := range readRecordedRequests(t, recorded) {
		if req["method"] == "_x.ai/session/delete" {
			t.Fatalf("unexpected native deletion: %v", req)
		}
	}
	change(id, home, capri.RestoreSession, true)
	change("offline", home, capri.DeleteVisibleSession, true)
	params := findRequest(t, readRecordedRequests(t, recorded), "_x.ai/session/delete")["params"].(map[string]any)
	if params["sessionId"] != "offline" || params["cwd"] != home {
		t.Fatal(params)
	}
}

func TestGrokDirectDeleteRequiresReadableArchive(t *testing.T) {
	s, d, home, recorded := grokCatalogServer(t)
	id := createActiveSessionIn(t, s, home, "grok")
	if err := os.MkdirAll(config.Dir(), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(config.Dir(), "grok-archived.json"), []byte("["), 0600); err != nil {
		t.Fatal(err)
	}
	rec := postJSON(t, s, capri.ChangeArchivePath, `{"runtimeId":"grok","sessionId":"`+id+`","cwd":"`+home+`","action":"deleteDirect"}`)
	if rec.Code == 200 || !d.HasSession(id) {
		t.Fatalf("unreadable archive: %d %s", rec.Code, rec.Body.String())
	}
	for _, req := range readRecordedRequests(t, recorded) {
		if req["method"] == "_x.ai/session/delete" {
			t.Fatal("unreadable archive reached native deletion")
		}
	}
}

func TestGrokMcpTargetsRequestedSession(t *testing.T) {
	s, d, home, recorded := grokCatalogServer(t)
	id := createActiveSessionIn(t, s, home, "grok")
	if _, err := d.LoadSession(t.Context(), "another", home); err != nil || d.ActiveSessionID() != "another" {
		t.Fatalf("activate second session: %v", err)
	}
	target := `{"sessionId":"` + id + `"`
	wantOK(t, postJSON(t, s, capri.CatalogMcpPath, target+`}`))
	wantOK(t, postJSON(t, s, capri.CatalogMcpManagePath, target+`,"action":"toggle","name":"fs","enabled":true}`))
	wantOK(t, postJSON(t, s, capri.CatalogMcpManagePath, target+`,"action":"toggleTool","name":"fs","tool":"read","enabled":false}`))
	wantOK(t, postJSON(t, s, capri.CatalogMcpPath, `{"runtimeId":"grok"}`))
	requests := readRecordedRequests(t, recorded)
	for method, key := range map[string]string{"list": "sessionId", "toggle": "session_id", "toggle_tool": "session_id"} {
		params := findRequest(t, requests, "_x.ai/mcp/"+method)["params"].(map[string]any)
		if params[key] != id {
			t.Fatalf("%s: %v", method, params)
		}
	}
	if params := requests[len(requests)-1]["params"].(map[string]any); params["sessionId"] != nil {
		t.Fatalf("runtime read borrowed active session: %v", params)
	}
}

func TestGrokCatalogRejectsUnboundWrites(t *testing.T) {
	s, _, home, recorded := grokCatalogServer(t)
	createActiveSessionIn(t, s, home, "grok")
	for path, body := range map[string]string{
		capri.CatalogMcpManagePath:    `{"runtimeId":"grok","action":"toggle","name":"fs","enabled":false}`,
		capri.CatalogSkillsManagePath: `{"runtimeId":"grok","name":"verify","enabled":true}`,
		capri.CatalogHooksManagePath:  `{"runtimeId":"grok","action":"reload"}`,
	} {
		if rec := postJSON(t, s, path, body); rec.Code != 422 {
			t.Fatalf("%s: %d %s", path, rec.Code, rec.Body.String())
		}
	}
	for _, req := range readRecordedRequests(t, recorded) {
		switch req["method"] {
		case "_x.ai/skills/toggle", "_x.ai/hooks/action", "_x.ai/mcp/toggle":
			t.Fatalf("unexpected native write: %v", req)
		}
	}
}

func TestGrokCatalogSurfacesNativeFailures(t *testing.T) {
	t.Setenv("CAPRI_FIXTURE_CATALOG_RESPONSES", `{
		"_x.ai/mcp/list":{"result":null,"error":"MCP failed"},
		"_x.ai/mcp/toggle":{"result":{"ok":false}},
		"_x.ai/mcp/toggle_tool":{"result":{"success":false}},
		"_x.ai/skills/list":{"result":null,"error":"Skills failed"},
		"_x.ai/skills/toggle":{"result":{"skills":[{"name":"verify","enabled":false}]}},
		"_x.ai/hooks/list":{"result":{"error":{"message":"Hooks failed"}}},
		"_x.ai/hooks/action":{"result":{"status":"validation_error","message":"Invalid hook"}},
		"_x.ai/workflows/list":{"result":null,"error":"Workflows failed"}
	}`)
	s, _, home, _ := grokCatalogServer(t)
	id := createActiveSessionIn(t, s, home, "grok")
	for _, tc := range []struct{ path, args string }{
		{capri.CatalogMcpPath, ""},
		{capri.CatalogMcpManagePath, `,"action":"toggle","name":"fs","enabled":true`},
		{capri.CatalogMcpManagePath, `,"action":"toggleTool","name":"fs","tool":"read","enabled":true`},
		{capri.CatalogSkillsPath, ""},
		{capri.CatalogSkillsManagePath, `,"name":"verify","enabled":true`},
		{capri.CatalogHooksPath, ""},
		{capri.CatalogHooksManagePath, `,"action":"reload"`},
		{capri.CatalogWorkflowsPath, ""},
	} {
		rec := postJSON(t, s, tc.path, `{"sessionId":"`+id+`"`+tc.args+`}`)
		if (rec.Code != 409 && rec.Code != 200) || decodeBody(t, rec)["ok"] != false {
			t.Errorf("%s: %s", tc.path, rec.Body.String())
		}
	}
}

func TestGrokSkillToggleRejectsNativeError(t *testing.T) {
	t.Setenv("CAPRI_FIXTURE_CATALOG_RESPONSES", `{"_x.ai/skills/toggle":{"result":null,"error":"Skill not found"}}`)
	s, _, home, _ := grokCatalogServer(t)
	id := createActiveSessionIn(t, s, home, "grok")
	rec := postJSON(t, s, capri.CatalogSkillsManagePath, `{"sessionId":"`+id+`","name":"missing","enabled":true}`)
	body := decodeBody(t, rec)
	if body["ok"] != false || body["error"] != "Skill not found" {
		t.Fatal(body)
	}
}
