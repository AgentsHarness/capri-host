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
	if !caps["example.notes.manage"] || caps["example.unregistered"] || !caps[capri.HostGoalManage] || caps[capri.GrokExtensions] {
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
	if rec := postJSON(t, s, "/api/host/goal/set", base+`,"objective":"finish"}`); rec.Code != 200 {
		t.Fatal(rec.Body)
	}
	for _, route := range []string{"/api/goal/status", "/api/host/goal/status", capri.UpdatesPath} {
		out := decodeBody(t, postJSON(t, s, route, base+`}`))
		goal, _ := out["goal"].(map[string]any)
		if goal["objective"] != "finish" || goal["sessionId"] != id {
			t.Fatalf("%s: %v", route, out)
		}
	}
	if rec := postJSON(t, s, "/api/host/goal/clear", `{}`); rec.Code != 400 || driver.goal == nil {
		t.Fatal("unscoped mutation", rec.Body)
	}
	if _, _, err := host.PromptWithOpts(t.Context(), id, []capri.ContentBlock{{"type": "text", "text": "busy"}}, capri.PromptOpts{MessageID: "busy"}); err != nil {
		t.Fatal(err)
	}
	if rec := postJSON(t, s, path, request); rec.Code != 409 || driver.calls != 1 {
		t.Fatalf("idle guard or denied call reached provider: %d %s, calls=%d", rec.Code, rec.Body, driver.calls)
	}
}

func TestProviderAliasesAreMountedAndShareState(t *testing.T) {
	s, _ := newFakeAgentServer(t)
	mux := s.routeMux()
	for legacy, path := range capri.ExtensionPaths() {
		mounted := false
		for _, method := range []string{"GET", "POST"} {
			_, old := mux.Handler(httptest.NewRequest(method, legacy, nil))
			_, current := mux.Handler(httptest.NewRequest(method, path, nil))
			if old == method+" "+legacy {
				mounted = true
				if current != method+" "+path {
					t.Errorf("%s missing %s alias %s", legacy, method, path)
				}
			}
		}
		if !mounted {
			t.Errorf("unknown route in wire contract: %s", legacy)
		}
	}
	id := createActiveSession(t, s)
	if rec := postJSON(t, s, "/api/extensions/grok/memory/toggle", `{"sessionId":"`+id+`","enabled":false}`); rec.Code != 200 {
		t.Fatal(rec.Body)
	}
	for _, path := range []string{"/api/memory-list", "/api/extensions/grok/memory/list"} {
		result := decodeBody(t, postJSON(t, s, path, `{"sessionId":"`+id+`"}`))["result"].(map[string]any)
		if result["enabled"] != false || result["disabled_reason"] != "session_toggle" {
			t.Fatal(path, result)
		}
	}
}
