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
	return capri.RuntimeInfo{ID: "worker", Available: true, Capabilities: map[string]bool{capri.TaskList: true, capri.TaskKill: true}}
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
	driver.emit(protocol.Event{Type: protocol.TaskBackgrounded, Task: &capri.ActivityTask{TaskID: "same", Command: "work"}})
	driver.emit(protocol.Event{Type: protocol.TaskCompleted, Task: &capri.ActivityTask{TaskID: "same"}})
	for _, kind := range []string{"task_backgrounded", "task_completed"} {
		e := waitEvent(t, ch, func(ev capri.Event) bool { return ev["type"] == kind })
		if e["sessionId"] != second {
			t.Fatal(e)
		}
	}
}
