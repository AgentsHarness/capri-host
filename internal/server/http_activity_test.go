package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type activityDriver struct {
	minimalDriver
	reads atomic.Int32
	emit  func(protocol.Event)
}

func (d *activityDriver) Info() capri.RuntimeInfo {
	return capri.RuntimeInfo{ID: "worker", Available: true, Capabilities: map[string]bool{capri.TaskList: true, capri.TaskKill: true, capri.SubagentMessage: true}}
}

func (d *activityDriver) Open(ctx context.Context, opts protocol.OpenOptions, sink protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	d.emit = sink.Emit
	return d.minimalDriver.Open(ctx, opts, sink)
}

func (d *activityDriver) ActivityTasks(ctx context.Context, source protocol.HistorySource) (protocol.ActivityRows[capri.ActivityTask], error) {
	d.reads.Add(1)
	return protocol.ActivityRows[capri.ActivityTask]{Items: []capri.ActivityTask{{TaskID: "same", Running: true, Command: source.NativeID}, {TaskID: "other", SessionID: "other", Running: true}}}, nil
}

func TestActivityTaskOnlyDriver(t *testing.T) {
	dir := t.TempDir()
	driver := new(activityDriver)
	manager := runtime.New(runtime.Config{Dir: dir}, driver, minimalDriver{})
	defer manager.Shutdown()
	s := New(config.Config{}, manager)
	first := createActiveSessionIn(t, s, dir, "worker")
	second := createActiveSessionIn(t, s, dir, "worker")
	basic := createActiveSessionIn(t, s, dir, "example")
	hello := readSSEHello(t, s)
	for _, path := range []string{capri.StatusPath, capri.RuntimesPath} {
		rec := httptest.NewRecorder()
		s.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "http://127.0.0.1"+path, nil))
		if !reflect.DeepEqual(hello["runtimes"], decodeBody(t, rec)["runtimes"]) {
			t.Fatal(path)
		}
	}
	for _, r := range manager.Snapshot().Runtimes {
		if r.CapabilityVersion != capri.CapabilityVersion || r.Capabilities[capri.TaskList] != (r.ID == "worker") || r.Capabilities[capri.TaskKill] {
			t.Fatal(r)
		}
	}
	for body, code := range map[string]int{`{}`: 400, `{"sessionId":"missing"}`: 404, `{"sessionId":"` + basic + `"}`: 422, `{"sessionId":"` + first + `","cwd":"/other"}`: 404, `{"sessionId":"` + first + `","runtimeId":"example"}`: 404} {
		if rec := postJSON(t, s, capri.ActivityPath, body); rec.Code != code {
			t.Fatalf("%s: %d", body, rec.Code)
		}
	}
	for _, id := range []string{first, second} {
		body := fmt.Sprintf(`{"sessionId":%q,"runtimeId":"worker","cwd":%q}`, id, dir)
		rec := postJSON(t, s, capri.ActivityPath, body)
		var got struct{ Result capri.Activity }
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		a := got.Result
		if a.SessionID != id || a.Tasks.State != "ok" || a.Tasks.Complete || len(a.Tasks.Items) != 1 || a.Tasks.Items[0].Command != "native-"+id || a.Tasks.Items[0].SessionID != id || a.Probe.State != "unsupported" || a.Subagents.State != "unsupported" || a.Detached != nil {
			t.Fatal(rec.Body)
		}
		for path, extra := range map[string]string{"task-output": "taskId", "task-kill": "taskId", "subagent-cancel": "subagentId", "terminal/background": "terminalId"} {
			rec := postJSON(t, s, "/api/"+path, fmt.Sprintf(`{"sessionId":%q,%q:"same"}`, id, extra))
			if rec.Code != 422 {
				t.Fatalf("%s: %d", path, rec.Code)
			}
		}
	}
	if driver.reads.Load() != 2 {
		t.Fatal(driver.reads.Load())
	}
	ch, unsub := manager.Subscribe()
	defer unsub()
	// A provider action ID and a task ID may coincide, and neither is a child session ID.
	driver.emit(protocol.Event{Type: protocol.TaskBackgrounded, Task: &capri.ActivityTask{TaskID: "foreign", SessionID: first}})
	driver.emit(protocol.Event{Type: protocol.SubagentSpawned, Subagent: &capri.ActivitySubagent{SubagentID: "foreign", ParentSessionID: first}})
	driver.emit(protocol.Event{Type: protocol.TaskBackgrounded, Task: &capri.ActivityTask{TaskID: "same", Command: "work"}})
	driver.emit(protocol.Event{Type: protocol.TaskCompleted, Task: &capri.ActivityTask{TaskID: "same", Failed: true}})
	turns := 3
	agent := &capri.ActivitySubagent{SubagentID: "same", ChildSessionID: "child", TurnCount: &turns}
	driver.emit(protocol.Event{Type: protocol.SubagentSpawned, Subagent: agent})
	driver.emit(protocol.Event{Type: protocol.SubagentFinished, Subagent: agent, SubagentStatus: "cancelled"})
	page, err := manager.SessionUpdates(t.Context(), second, dir)
	if err != nil || len(page.Updates) != 4 || agent.ParentSessionID != "" {
		t.Fatal(page, err, agent)
	}
	for i, kind := range []string{"task_backgrounded", "task_completed", "subagent_spawned", "subagent_finished"} {
		e := waitEvent(t, ch, func(ev capri.Event) bool { return ev["type"] == kind })
		update := e["update"].(map[string]any)
		params := page.Updates[i].(map[string]any)["params"].(map[string]any)
		if e["sessionId"] != second || !reflect.DeepEqual(update, params["update"]) {
			t.Fatal(e, params)
		}
		if i < 2 {
			if update["taskId"] != "same" || update["sessionId"] != second || update["running"] != (i == 0) || i == 1 && update["failed"] != true {
				t.Fatal(update)
			}
		} else if update["subagentId"] != "same" || update["childSessionId"] != "child" || update["parentSessionId"] != second || update["turnCount"] != 3.0 || i == 3 && update["status"] != "cancelled" {
			t.Fatal(update)
		}
	}
}

type messageDriver struct {
	minimalDriver
	info    capri.RuntimeInfo
	parent  string
	calls   int
	source  protocol.HistorySource
	message capri.SubagentMessagePayload
}

func (d *messageDriver) Info() capri.RuntimeInfo { return d.info }

func (d *messageDriver) MessageActivitySubagent(_ context.Context, source protocol.HistorySource, msg capri.SubagentMessagePayload) (map[string]any, error) {
	d.calls++
	if source.ID != d.parent || msg.AgentAddress != "sa-123" {
		return nil, protocol.ErrNotFound
	}
	d.source, d.message = source, msg
	return map[string]any{"queued": msg.Queue}, nil
}

func TestSubagentMessageEndpoint(t *testing.T) {
	dir := t.TempDir()
	owner := &messageDriver{info: capri.RuntimeInfo{ID: "sender", Available: true, Capabilities: map[string]bool{capri.SubagentMessage: true}}}
	undeclared := &messageDriver{info: capri.RuntimeInfo{ID: "undeclared", Available: true}}
	manager := runtime.New(runtime.Config{Dir: dir}, new(activityDriver), owner, undeclared)
	defer manager.Shutdown()
	s := New(config.Config{}, manager)
	id := createActiveSessionIn(t, s, dir, owner.info.ID)
	owner.parent = id
	other := createActiveSessionIn(t, s, dir, owner.info.ID)
	noMethod := createActiveSessionIn(t, s, dir, "worker")
	noGrant := createActiveSessionIn(t, s, dir, undeclared.info.ID)
	for _, info := range manager.Snapshot().Runtimes {
		if info.Capabilities[capri.SubagentMessage] != (info.ID == owner.info.ID) {
			t.Fatal(info)
		}
	}

	for body, code := range map[string]int{
		`{`: 400,
		`{"agentAddress":"sa-123","text":"hello"}`:                                             400,
		`{"sessionId":"` + id + `","text":"hello"}`:                                            400,
		`{"sessionId":"` + id + `","subagentId":"sa-123","content":[]}`:                        400,
		`{"sessionId":"` + id + `","message":{"agentAddress":"sa-123","content":[{}]}}`:        400,
		`{"sessionId":"missing","subagentId":"sa-123","text":"hello"}`:                         404,
		`{"sessionId":"` + id + `","runtimeId":"worker","subagentId":"sa-123","text":"hello"}`: 404,
		`{"sessionId":"` + id + `","cwd":"/other","subagentId":"sa-123","text":"hello"}`:       404,
		`{"sessionId":"` + noMethod + `","subagentId":"sa-123","text":"hello"}`:                422,
		`{"sessionId":"` + noGrant + `","subagentId":"sa-123","text":"hello"}`:                 422,
	} {
		if rec := postJSON(t, s, capri.SubagentMessagePath, body); rec.Code != code {
			t.Fatalf("%s: %d %s", body, rec.Code, rec.Body)
		}
	}
	if owner.calls != 0 || undeclared.calls != 0 {
		t.Fatal("invalid or unsupported message reached a driver")
	}

	check := func(body string, want capri.SubagentMessagePayload) {
		t.Helper()
		res := wantOK(t, postJSON(t, s, capri.SubagentMessagePath, body))["result"].(map[string]any)
		if res["queued"] != want.Queue || !reflect.DeepEqual(owner.message, want) {
			t.Fatal(res, owner.message)
		}
		if owner.source.ID != id || owner.source.NativeID != "native-"+id || owner.source.Cwd != dir {
			t.Fatal(res, owner.message, owner.source)
		}
	}
	check(`{"sessionId":"`+id+`","agentAddress":"sa-123","text":"hello subagent"}`, capri.SubagentMessagePayload{
		AgentAddress: "sa-123", Content: []any{map[string]any{"type": "text", "text": "hello subagent"}},
	})
	check(`{"sessionId":"`+id+`","subagentId":"sa-123","queue":true,"content":[{"type":"text","text":"later"}]}`, capri.SubagentMessagePayload{
		AgentAddress: "sa-123", Queue: true, Content: []any{map[string]any{"type": "text", "text": "later"}},
	})
	msg := capri.SubagentMessagePayload{AgentAddress: "sa-123", Queue: true, Content: []any{
		map[string]any{"type": "text", "text": "first"},
		map[string]any{"type": "custom", "data": map[string]any{"keep": true}},
	}}
	body, err := json.Marshal(capri.ActivityRequest{
		Target: capri.Target{SessionID: id, Cwd: dir}, RuntimeID: owner.info.ID,
		SubagentID: "fallback", Text: "fallback", SubagentMessagePayload: msg,
	})
	if err != nil {
		t.Fatal(err)
	}
	check(string(body), msg)
	if rec := postJSON(t, s, capri.SubagentMessagePath, `{"sessionId":"`+other+`","agentAddress":"sa-123","text":"hello"}`); rec.Code != 404 || owner.calls != 4 {
		t.Fatalf("foreign child: %d %s, calls=%d", rec.Code, rec.Body, owner.calls)
	}
	owner.info.Available = false
	if rec := postJSON(t, s, capri.SubagentMessagePath, string(body)); rec.Code != 422 || owner.calls != 4 {
		t.Fatalf("unavailable owner: %d %s, calls=%d", rec.Code, rec.Body, owner.calls)
	}
}
