package server

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// A provider with no ACP surface uses the public session ID for goals and
// receives the native ID separately for a private, session-bound action.
type exampleProvider struct {
	minimalDriver
	read, write bool
	calls       int
	goal        map[string]any
}

func (d *exampleProvider) Info() capri.RuntimeInfo {
	info := d.minimalDriver.Info()
	info.Capabilities["example.notes"] = d.read
	info.Capabilities["example.notes.manage"] = d.write
	info.Capabilities["example.unregistered"] = true
	info.Capabilities[capri.HostGoal] = true
	info.Capabilities[capri.HostGoalManage] = true
	return info
}

func (d *exampleProvider) SessionExtensions() []protocol.Extension {
	return []protocol.Extension{
		{Name: "notes/read", Capability: "example.notes", Run: d.notes},
		{Name: "notes/save", Capability: "example.notes.manage", Idle: true, Run: d.notes},
	}
}

func (d *exampleProvider) notes(_ context.Context, source protocol.HistorySource, raw json.RawMessage) (any, error) {
	var params struct{ Text string }
	if err := json.Unmarshal(raw, &params); err != nil {
		return nil, protocol.ErrInvalid
	}
	d.calls++
	return map[string]any{"session": source.ID, "native": source.NativeID, "cwd": source.Cwd, "text": params.Text}, nil
}

func (d *exampleProvider) GoalSet(_ context.Context, id, objective string, _ int64) (map[string]any, error) {
	d.goal = map[string]any{"sessionId": id, "objective": objective, "status": "active"}
	return d.goal, nil
}

func (d *exampleProvider) GoalStatus(id string) (map[string]any, error) {
	if d.goal["sessionId"] != id {
		return nil, nil
	}
	return d.goal, nil
}

func (d *exampleProvider) GoalPause(string) (map[string]any, error) {
	return nil, protocol.ErrUnsupported
}
func (d *exampleProvider) GoalResume(string) (map[string]any, error) {
	return nil, protocol.ErrUnsupported
}
func (d *exampleProvider) GoalClear(string) (map[string]any, error) {
	d.goal = nil
	return nil, nil
}

type missingExample struct{ *exampleProvider }

func (driver missingExample) Info() capri.RuntimeInfo {
	info := driver.exampleProvider.Info()
	info.Available = false
	return info
}

func TestRuntimeRefreshBindsNewExtensionHandlers(t *testing.T) {
	dir := t.TempDir()
	absent := missingExample{&exampleProvider{read: true}}
	installed := &exampleProvider{read: true}
	host := runtime.New(runtime.Config{Dir: dir, HostID: "device", Discover: func(string) protocol.Driver {
		return installed
	}}, absent)
	defer host.Shutdown()
	server := New(config.Config{}, host)
	if host.Snapshot().Ready {
		t.Fatal("missing driver reported ready")
	}
	if status := decodeBody(t, getJSON(t, server, "/api/runtimes")); status["ready"] != false {
		t.Fatal("reading the runtime catalog started discovery", status)
	}
	t.Setenv("SHELL", "/nonexistent/capri-test-shell")
	status := decodeBody(t, getJSON(t, server, "/api/runtimes?refresh=1"))
	if status["ready"] != true || status["hostId"] != "device" || status["defaultRuntimeId"] != "example" {
		t.Fatal(status)
	}
	id := createActiveSessionIn(t, server, dir, "example")
	reply := postJSON(t, server, "/api/extensions/example/notes/read", `{"sessionId":"`+id+`"}`)
	if reply.Code != 200 || installed.calls != 1 || absent.calls != 0 {
		t.Fatal(reply.Body.String(), installed.calls, absent.calls)
	}
}

func TestSessionExtensionsAndGoalsWithoutACP(t *testing.T) {
	dir := t.TempDir()
	driver := &exampleProvider{read: true, write: true}
	host := runtime.New(runtime.Config{Dir: dir, HostID: "h"}, driver)
	defer host.Shutdown()
	s := New(config.Config{}, host)
	id := createActiveSessionIn(t, s, dir, "example")
	base := `{"sessionId":"` + id + `","cwd":` + quotedPath(t, dir)
	const path = "/api/extensions/example/notes/save"
	request := base + `,"runtimeId":"example","nativeId":"wrong","text":"hello"}`
	caps := host.Snapshot().Runtimes[0].Capabilities
	if !caps["example.notes.manage"] || caps["example.unregistered"] || !caps[capri.HostGoalManage] {
		t.Fatal(caps)
	}
	res := decodeBody(t, postJSON(t, s, path, request))
	row, _ := res["result"].(map[string]any)
	if row["session"] != id || row["native"] != "native-"+id || row["cwd"] != dir || row["text"] != "hello" {
		t.Fatal(res)
	}
	for body, code := range map[string]int{
		`{}`: 400, `{"sessionId":"missing"}`: 404, base + `,"session_id":"other"}`: 400,
		base + `,"runtimeId":"wrong"}`: 404, `{"sessionId":"` + id + `","cwd":"/wrong"}`: 404,
	} {
		if rec := postJSON(t, s, path, body); rec.Code != code {
			t.Errorf("%s: %d %s", body, rec.Code, rec.Body)
		}
	}
	if rec := postJSON(t, s, "/api/extensions/example/unregistered", request); rec.Code < 400 {
		t.Fatalf("unregistered operation dispatched: %d", rec.Code)
	}
	for _, grants := range [][2]bool{{true, false}, {false, true}} {
		driver.read, driver.write = grants[0], grants[1]
		if rec := postJSON(t, s, path, request); rec.Code != 422 || host.Snapshot().Runtimes[0].Capabilities["example.notes.manage"] {
			t.Fatal(grants, rec.Code, rec.Body)
		}
	}
	driver.read, driver.write = true, true
	if rec := postJSON(t, s, capri.HostGoalSetPath, base+`,"objective":"finish"}`); rec.Code != 200 {
		t.Fatal(rec.Body)
	}
	for _, route := range []string{capri.HostGoalStatusPath, capri.UpdatesPath} {
		out := decodeBody(t, postJSON(t, s, route, base+`}`))
		goal, _ := out["goal"].(map[string]any)
		if goal["objective"] != "finish" || goal["sessionId"] != id {
			t.Fatalf("%s: %v", route, out)
		}
	}
	if rec := postJSON(t, s, capri.HostGoalClearPath, `{}`); rec.Code != 400 || driver.goal == nil {
		t.Fatal("unscoped mutation", rec.Body)
	}
	if _, _, err := host.PromptWithOpts(t.Context(), id, []capri.ContentBlock{{"type": "text", "text": "busy"}}, capri.PromptOpts{MessageID: "busy"}); err != nil {
		t.Fatal(err)
	}
	if rec := postJSON(t, s, path, request); rec.Code != 409 || driver.calls != 1 {
		t.Fatalf("idle guard or denied call reached provider: %d %s, calls=%d", rec.Code, rec.Body, driver.calls)
	}
}

func TestExtensionRoutesAreScoped(t *testing.T) {
	s, _ := newFakeAgentServer(t)
	mux := s.routeMux()
	for _, path := range []string{"/api/xai-call", "/api/permission-response", "/api/goal/set", "/api/memory-list", "/api/session-plan", "/api/session-fork", "/api/compact", "/api/rewind-execute", "/api/task-list", "/api/search/content", "/api/git/status", "/api/models/list"} {
		if _, pattern := mux.Handler(httptest.NewRequest("POST", path, nil)); pattern != "" {
			t.Errorf("unexpected route %s", pattern)
		}
	}
	id := createActiveSession(t, s)
	if rec := postJSON(t, s, capri.GrokMemoryTogglePath, `{"sessionId":"`+id+`","enabled":false}`); rec.Code != 200 {
		t.Fatal(rec.Body)
	}
	result := decodeBody(t, postJSON(t, s, capri.GrokMemoryListPath, `{"sessionId":"`+id+`"}`))["result"].(map[string]any)
	if result["enabled"] != false || result["disabled_reason"] != "session_toggle" {
		t.Fatal(result)
	}
}

type sharedCatalogDriver struct {
	minimalDriver
	id    string
	label string
}

func (d *sharedCatalogDriver) Info() capri.RuntimeInfo {
	return capri.RuntimeInfo{
		ID:        d.id,
		Name:      d.id,
		Available: true,
		Capabilities: map[string]bool{
			capri.CatalogMcp:           true,
			capri.CatalogMcpManage:     true,
			capri.CatalogPlugins:       true,
			capri.CatalogPluginsManage: true,
		},
	}
}

func (d *sharedCatalogDriver) SessionExtensions() []protocol.Extension {
	return []protocol.Extension{
		{Name: "plugins/list", Capability: capri.CatalogPlugins, Run: func(context.Context, protocol.HistorySource, json.RawMessage) (any, error) {
			return []any{}, nil
		}},
		{Name: "plugins/manage", Capability: capri.CatalogPluginsManage, Run: func(context.Context, protocol.HistorySource, json.RawMessage) (any, error) {
			return map[string]any{"ok": true}, nil
		}},
		{Name: "mcp/list", Capability: capri.CatalogMcp, Run: func(_ context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
			return []map[string]any{{"name": d.label, "status": "connected", "tools": []any{}}}, nil
		}},
		{Name: "mcp/manage", Capability: capri.CatalogMcpManage, Idle: true, Run: func(_ context.Context, src protocol.HistorySource, _ json.RawMessage) (any, error) {
			return map[string]any{"driver": d.id, "session": src.ID}, nil
		}},
	}
}

func TestSharedCatalogRoutesDispatchBySessionOwner(t *testing.T) {
	dir := t.TempDir()
	alpha := &sharedCatalogDriver{id: "alpha", label: "alpha-mcp"}
	beta := &sharedCatalogDriver{id: "beta", label: "beta-mcp"}
	host := runtime.New(runtime.Config{Dir: dir, HostID: "h"}, alpha, beta)
	defer host.Shutdown()
	s := New(config.Config{}, host)

	sidA := createActiveSessionIn(t, s, dir, "alpha")
	sidB := createActiveSessionIn(t, s, dir, "beta")

	resA := decodeBody(t, postJSON(t, s, capri.CatalogMcpPath, `{"sessionId":"`+sidA+`"}`))["result"].([]any)
	if len(resA) != 1 || resA[0].(map[string]any)["name"] != "alpha-mcp" {
		t.Fatalf("unexpected alpha mcp/list: %#v", resA)
	}
	resB := decodeBody(t, postJSON(t, s, capri.CatalogMcpPath, `{"sessionId":"`+sidB+`","runtimeId":"beta"}`))["result"].([]any)
	if len(resB) != 1 || resB[0].(map[string]any)["name"] != "beta-mcp" {
		t.Fatalf("unexpected beta mcp/list: %#v", resB)
	}
	// Mismatched runtimeId must never route to another driver.
	if rec := postJSON(t, s, capri.CatalogMcpPath, `{"sessionId":"`+sidA+`","runtimeId":"beta"}`); rec.Code != 404 {
		t.Fatalf("expected 404 on runtimeId mismatch, got %d %s", rec.Code, rec.Body.String())
	}
	for _, tc := range []struct{ path, action string }{
		{capri.CatalogMcpManagePath, "toggleTool"},
		{capri.CatalogPluginsManagePath, "toggle"},
		{capri.CatalogPluginsManagePath, "check"},
		{capri.CatalogPluginsManagePath, "update"},
	} {
		body := `{"sessionId":"` + sidA + `","action":"` + tc.action + `"}`
		if rec := postJSON(t, s, tc.path, body); rec.Code != 422 {
			t.Errorf("missing grant %s: %d %s", tc.action, rec.Code, rec.Body.String())
		}
	}
	for _, action := range []string{"toggle", "add", "remove", "reload"} {
		wantOK(t, postJSON(t, s, capri.CatalogMcpManagePath, `{"sessionId":"`+sidA+`","action":"`+action+`"}`))
	}
}
