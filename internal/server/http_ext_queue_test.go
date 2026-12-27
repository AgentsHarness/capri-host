package server

import (
	"context"
	"fmt"
	"net/http"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// http_ext_queue_test.go — 队列端点测试（通知发送与参数校验）。

// 队列端点必须把改动以 fire-and-forget 通知（无 JSON-RPC id）发给 agent：
// grok 侧只在 ext_notification 处理 x.ai/queue/*（ext_method 无对应分支，
// request 型会回 -32601 → 宿主降级 ok:false，队列操作静默失效）。TUI 同款
// （xai-grok-pager app/effects/mod.rs 全以 ExtNotification 发送）；wire
// 键按 shell 侧 parse_queue_edit_command 的约定（id/orderedIds/newText/
// expectedVersion），sessionId 显式指定目标会话。
func TestQueueEndpointsSendNotifications(t *testing.T) {
	notifPath := filepath.Join(t.TempDir(), "notifs.jsonl")
	t.Setenv(ACPHostFakeAgentRecordNotifs, notifPath)
	s, _ := newFakeAgentServer(t)
	createActiveSession(t, s)
	wantOK(t, postJSON(t, s, "/api/session-resume", `{"sessionId":"sess-B","cwd":"/tmp"}`))
	wantOK(t, postJSON(t, s, "/api/session-resume", `{"sessionId":"sess-new","cwd":"/ws"}`))

	calls := []struct {
		path string
		body string
		want map[string]any
	}{
		{"/api/queue/remove", `{"sessionId":"sess-new","id":"p1"}`,
			map[string]any{"sessionId": "sess-new", "id": "p1"}},
		{"/api/queue/remove", `{"sessionId":"sess-new","id":"p2","expectedVersion":3}`,
			map[string]any{"sessionId": "sess-new", "id": "p2", "expectedVersion": float64(3)}},
		{"/api/queue/clear", `{"sessionId":"sess-new"}`,
			map[string]any{"sessionId": "sess-new"}},
		{"/api/queue/reorder", `{"sessionId":"sess-new","ids":["a","b"]}`,
			map[string]any{"sessionId": "sess-new", "orderedIds": []any{"a", "b"}}},
		{"/api/queue/edit", `{"sessionId":"sess-new","id":"p3","newText":"x"}`,
			map[string]any{"sessionId": "sess-new", "id": "p3", "newText": "x"}},
		{"/api/queue/interject", `{"sessionId":"sess-new","id":"p4"}`,
			map[string]any{"sessionId": "sess-new", "id": "p4"}},
		{"/api/queue/interject", `{"sessionId":"sess-new","id":"p4","newText":"y","expectedVersion":1}`,
			map[string]any{"sessionId": "sess-new", "id": "p4", "newText": "y", "expectedVersion": float64(1)}},
		{"/api/queue/hold-edit", `{"sessionId":"sess-new","id":"p5"}`,
			map[string]any{"sessionId": "sess-new", "id": "p5"}},
		{"/api/queue/release-edit", `{"sessionId":"sess-new","id":"p5"}`,
			map[string]any{"sessionId": "sess-new", "id": "p5"}},
		// 指定后台会话时必须直达该会话。
		{"/api/queue/remove", `{"id":"p6","sessionId":"sess-B"}`,
			map[string]any{"sessionId": "sess-B", "id": "p6"}},
		{"/api/queue/clear", `{"sessionId":"sess-B"}`,
			map[string]any{"sessionId": "sess-B"}},
		{"/api/queue/interject", `{"id":"p7","sessionId":"sess-B","newText":"z"}`,
			map[string]any{"sessionId": "sess-B", "id": "p7", "newText": "z"}},
		{"/api/queue/reorder", `{"ids":["c"],"sessionId":"sess-B"}`,
			map[string]any{"sessionId": "sess-B", "orderedIds": []any{"c"}}},
		{"/api/queue/hold-edit", `{"id":"p8","sessionId":"sess-B"}`,
			map[string]any{"sessionId": "sess-B", "id": "p8"}},
		{"/api/queue/release-edit", `{"id":"p8","sessionId":"sess-B"}`,
			map[string]any{"sessionId": "sess-B", "id": "p8"}},
		{"/api/queue/edit", `{"id":"p9","newText":"w","sessionId":"sess-B"}`,
			map[string]any{"sessionId": "sess-B", "id": "p9", "newText": "w"}},
	}
	wantMethods := []string{
		"_x.ai/queue/remove", "_x.ai/queue/remove", "_x.ai/queue/clear",
		"_x.ai/queue/reorder", "_x.ai/queue/edit", "_x.ai/queue/interject",
		"_x.ai/queue/interject", "_x.ai/queue/hold_edit", "_x.ai/queue/release_edit",
		"_x.ai/queue/remove", "_x.ai/queue/clear", "_x.ai/queue/interject",
		"_x.ai/queue/reorder", "_x.ai/queue/hold_edit", "_x.ai/queue/release_edit",
		"_x.ai/queue/edit",
	}
	for _, c := range calls {
		rec := postJSON(t, s, c.path, c.body)
		wantOK(t, rec)
	}
	notifs := readRecordedNotifs(t, notifPath, len(calls))
	for i, m := range notifs {
		if m["method"] != wantMethods[i] {
			t.Fatalf("notif %d method = %v, want %s", i, m["method"], wantMethods[i])
		}
		if m["id"] != nil {
			t.Fatalf("notif %d has id %v — queue edits must be fire-and-forget notifications", i, m["id"])
		}
		params, _ := m["params"].(map[string]any)
		if !reflect.DeepEqual(params, calls[i].want) {
			t.Errorf("notif %d (%s) params = %v, want %v", i, wantMethods[i], params, calls[i].want)
		}
	}
}

// 队列端点校验：必填字段 400；无活动会话 404（通知无响应，sessionId 必须
// 由宿主解析，不能像 request 那样靠 agent 侧兜底）。
func TestQueueEndpointsValidation(t *testing.T) {
	s, _ := newFakeAgentServer(t)
	createActiveSession(t, s)

	bad := []struct {
		path string
		body string
	}{
		{"/api/queue/remove", `{}`},
		{"/api/queue/edit", `{}`},
		{"/api/queue/edit", `{"id":"p1"}`},
		{"/api/queue/interject", `{}`},
		{"/api/queue/hold-edit", `{}`},
		{"/api/queue/release-edit", `{}`},
	}
	for _, c := range bad {
		rec := postJSON(t, s, c.path, c.body)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s %s status = %d, want 400 (body=%s)", c.path, c.body, rec.Code, rec.Body.String())
		}
	}

	// 缺失 sessionId 直接拒绝。
	s2, _ := newFakeAgentServer(t)
	rec := postJSON(t, s2, "/api/queue/clear", `{}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("no-session status = %d, want 400 (body=%s)", rec.Code, rec.Body.String())
	}

	// An explicit ID must belong to a loaded native session.
	s3, _ := newFakeAgentServer(t)
	rec = postJSON(t, s3, "/api/queue/clear", `{"sessionId":"sess-B"}`)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("no-session-with-explicit-sid status = %d, want 404 (body=%s)", rec.Code, rec.Body.String())
	}
}

type queueHTTPDriver struct{ minimalDriver }
type queueHTTPPeer struct{ *minimalPeer }

func (queueHTTPDriver) Info() capri.RuntimeInfo {
	info := minimalDriver{}.Info()
	for _, key := range []string{capri.FollowUp, capri.Steer, capri.HostQueue, capri.QueueEdit, capri.QueueRemove, capri.QueueReorder, capri.QueueClear, capri.QueueInterject} {
		info.Capabilities[key] = true
	}
	return info
}
func (queueHTTPDriver) Open(_ context.Context, opts protocol.OpenOptions, sink protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	return &queueHTTPPeer{&minimalPeer{sink: sink, done: make(chan struct{})}}, protocol.OpenResult{NativeID: opts.ID}, nil
}
func (*queueHTTPPeer) Start(context.Context, protocol.Prompt) error         { return nil }
func (*queueHTTPPeer) Steer(context.Context, protocol.Prompt) (bool, error) { return true, nil }
func (*queueHTTPPeer) ClearQueue(context.Context) (int, error)              { return 0, nil }

func TestManagedQueueHTTPWithoutGrok(t *testing.T) {
	dir := t.TempDir()
	host := runtime.New(runtime.Config{Dir: dir}, queueHTTPDriver{})
	defer host.Shutdown()
	s := New(config.Config{}, host)
	sid := createActiveSessionIn(t, s, dir, "example")
	for _, pid := range []string{"active", "first", "second", "third"} {
		if _, _, err := host.PromptWithOpts(t.Context(), sid, []capri.ContentBlock{{"type": "text", "text": "same"}}, capri.PromptOpts{Meta: map[string]any{"promptId": pid}}); err != nil {
			t.Fatal(err)
		}
	}
	request := func(path, fields string, want int) {
		t.Helper()
		rec := postJSON(t, s, "/api/queue/"+path, fmt.Sprintf(`{"sessionId":%q%s}`, sid, fields))
		if rec.Code != want {
			t.Fatalf("%s: %d %s", path, rec.Code, rec.Body)
		}
	}
	request("edit", `,"id":"second","newText":"new"`, 200)
	request("edit", `,"id":"second","newText":"stale","expectedVersion":1`, 409)
	request("reorder", `,"ids":["second","first","third"]`, 200)
	request("remove", `,"id":"third","expectedVersion":1`, 200)
	request("interject", `,"id":"second","expectedVersion":1`, 409)
	request("interject", `,"id":"second","expectedVersion":2`, 200)
	request("edit", `,"id":"second","newText":"unsupported"`, 422)
	request("hold-edit", `,"id":"first"`, 422)
	request("release-edit", `,"id":"first"`, 422)
	request("remove", `,"id":"third"`, 409)
	state := host.QueueStatus(sid)
	rows := state["entries"].([]any)
	if len(rows) != 2 || rows[0].(map[string]any)["text"] != "new" || rows[0].(map[string]any)["behavior"] != capri.Steer {
		t.Fatal(state)
	}
	if rec := postJSON(t, s, "/api/queue/clear", `{}`); rec.Code != 400 {
		t.Fatal(rec.Code)
	}
	request("clear", "", 200)
	state = host.QueueStatus(sid)
	if len(state["entries"].([]any)) != 0 || state["runningPromptId"] != "active" {
		t.Fatal(state)
	}
}
