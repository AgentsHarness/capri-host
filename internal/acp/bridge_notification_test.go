package acp

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-hub/wire/session"
)

// bridge_notification_test.go — 通知 / sessionUpdate 语义化：
//   - Part 1: x.ai/* 通知 typed 化（14 个方法取代 ext_notification 兜底）。
//   - Part 2: sessionUpdate kind 分发（dispatchSessionUpdateKind）在两个
//     载体（官方 session/update 与 x.ai/session_notification）上单发
//     typed 事件；generic session_notification 仅保留给未建模 kind
//     （前向兼容载体）。

// ── Part 1: x.ai 通知 typed 化 ──────────────────────────────────────

// 保留的 x.ai 通知方法到达 typed SSE 事件（取代 ext_notification 兜底），
// params 原样透传；无第二个事件（typed 事件即唯一事件）。
func TestXaiNotificationTypedEvents(t *testing.T) {
	cases := []struct {
		method string
		want   string
	}{
		{"x.ai/queue/changed", "queue_changed"},
		{"x.ai/mcp/init_progress", "mcp_init_progress"},
		{"x.ai/session/interjection", "session_interjection"},
		{"x.ai/follow_ups", "follow_ups"},
	}
	for _, c := range cases {
		t.Run(c.method, func(t *testing.T) {
			b := NewBridge(GrokConfig{Bin: "/nonexistent/grok"})
			ch, unsub := b.Subscribe()
			defer unsub()
			params := map[string]any{"sessionId": "s1", "payload": "x"}
			b.handleXaiNotification(c.method, params)
			ev := <-ch
			if ev["type"] != c.want {
				t.Fatalf("event type = %v, want %s", ev["type"], c.want)
			}
			if c.want == "queue_changed" {
				params["queueRevision"] = uint64(1)
			}
			if !reflect.DeepEqual(ev["params"], params) {
				t.Errorf("params = %v, want verbatim %v", ev["params"], params)
			}
			if ev["sessionId"] != "s1" {
				t.Errorf("sessionId = %v, want s1", ev["sessionId"])
			}
			// typed 事件取代 ext_notification：不应再有第二个事件。
			select {
			case extra := <-ch:
				t.Fatalf("unexpected extra event: %v", extra)
			case <-time.After(50 * time.Millisecond):
			}
		})
	}
}

func TestCoreSessionUpdatePayloads(t *testing.T) {
	b, _ := readyBridge()
	ch, cancel := b.Subscribe()
	defer cancel()
	read := func(kind string, update, meta map[string]any, target any) {
		t.Helper()
		b.handleSessionUpdate(map[string]any{"sessionId": "s1", "update": update, "_meta": meta})
		data, err := json.Marshal(nextEvent(t, ch, kind))
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(data, target); err != nil {
			t.Fatalf("%s: %v", data, err)
		}
	}
	var chunk session.ChunkEventPayload
	read("chunk", map[string]any{
		"sessionUpdate": "agent_message_chunk", "_meta": map[string]any{"hideFromScrollback": true},
		"content": map[string]any{"type": "text", "text": "raw", "_meta": map[string]any{"displayText": "shown", "displayAsCron": true}},
	}, map[string]any{"agentTimestampMs": 110, "streamStartMs": 100}, &chunk)
	if chunk.SessionID != "s1" || chunk.Text != "raw" || chunk.DisplayText != "shown" || !chunk.DisplayAsCron || !chunk.HideFromScrollback || chunk.ElapsedMs != 10 {
		t.Fatal(chunk)
	}
	var thought session.ThoughtEventPayload
	read("thought", map[string]any{"sessionUpdate": "agent_thought_chunk", "content": map[string]any{"type": "text", "text": "thinking"}},
		map[string]any{"thoughtId": "item", "thoughtStartMs": 12}, &thought)
	if thought.Text != "thinking" || thought.ThoughtID != "item" || thought.ThoughtStartMs != 12 {
		t.Fatal(thought)
	}
	var tool session.ToolCallEventPayload
	var delta session.ToolCallUpdateEventPayload
	read("tool_call", map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t", "native": "specific"}, nil, &tool)
	read("tool_call_update", map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": "t", "status": "completed"}, nil, &delta)
	if tool.ToolCall["native"] != "specific" || delta.ToolCallUpdate["toolCallId"] != "t" || delta.ToolCallUpdate["status"] != "completed" {
		t.Fatal(tool, delta)
	}
	var usage session.UsageEventPayload
	read("usage", map[string]any{"sessionUpdate": "usage_update", "used": 5, "size": 100}, nil, &usage)
	if usage.Used == nil || *usage.Used != 5 || usage.Size != 100 {
		t.Fatal(usage)
	}
	var completed session.TurnCompletedEventPayload
	read("turn_completed", map[string]any{"sessionUpdate": "turn_completed"}, map[string]any{"promptId": "p"}, &completed)
	if completed.PromptID != "p" || completed.Update["prompt_id"] != "p" || completed.SessionID != "s1" {
		t.Fatal(completed)
	}
}

func TestLateCompletionCannotSettleNextPrompt(t *testing.T) {
	b, _ := readyBridge()
	feedUpdateFields(t, b, "s1", "user_message_chunk", map[string]any{"promptId": "next"})
	feedUpdateFields(t, b, "s1", "turn_completed", map[string]any{"prompt_id": "old"})
	if !b.SessionStateOf("s1").Busy {
		t.Fatal("old completion closed the next turn")
	}
	feedUpdateFields(t, b, "s1", "turn_completed", map[string]any{"prompt_id": "next"})
	if b.SessionStateOf("s1").Busy {
		t.Fatal("matching completion did not settle the next turn")
	}
}

func TestCancelledTargetsRunningPrompt(t *testing.T) {
	b, _ := readyBridge()
	b.sessions["s1"].activePromptID = "first"
	ch, cancel := b.Subscribe()
	defer cancel()
	b.CancelWithMeta("s1", map[string]any{"cancelTrigger": "send_now"})
	if ev := <-ch; ev["type"] != "cancelled" || ev["promptId"] != "first" || ev["cancelTrigger"] != "send_now" {
		t.Fatal(ev)
	}
	b.handleXaiNotification("x.ai/queue/changed", map[string]any{"sessionId": "s1", "running_prompt_id": "next"})
	if ev := <-ch; ev["type"] != "queue_changed" {
		t.Fatal(ev)
	}
	b.Cancel("s1")
	if ev := <-ch; ev["type"] != "cancelled" || ev["promptId"] != "next" {
		t.Fatal(ev)
	}
}

func TestXaiNormalizedControlNotifications(t *testing.T) {
	t.Run("prompt_complete normalizes to turn_completed", func(t *testing.T) {
		b := NewBridge(GrokConfig{Bin: "/nonexistent/grok"})
		ch, unsub := b.Subscribe()
		defer unsub()
		params := map[string]any{
			"sessionId":     "s1",
			"promptId":      "p-1",
			"stopReason":    "cancelled",
			"agentResult":   "stopped",
			"cancelTrigger": "send_now",
		}
		b.handleXaiNotification("x.ai/session/prompt_complete", params)
		ev := <-ch
		if ev["type"] != "turn_completed" || ev["sessionId"] != "s1" || ev["promptId"] != "p-1" {
			t.Fatalf("event = %v, want turn_completed for s1", ev)
		}
		upd, _ := ev["update"].(map[string]any)
		if upd["prompt_id"] != "p-1" || upd["stop_reason"] != "cancelled" || upd["agent_result"] != "stopped" {
			t.Errorf("update = %v, want normalized turn_completed fields", upd)
		}
		if !reflect.DeepEqual(ev["meta"], params) {
			t.Errorf("meta = %v, want original params %v", ev["meta"], params)
		}
	})

	t.Run("mcp elicit_complete normalizes to typed event", func(t *testing.T) {
		b := NewBridge(GrokConfig{Bin: "/nonexistent/grok"})
		ch, unsub := b.Subscribe()
		defer unsub()
		b.handleXaiNotification("x.ai/mcp/elicit_complete", map[string]any{
			"sessionId":     "s1",
			"elicitationId": "el-42",
			"serverName":    "linear",
		})
		ev := <-ch
		if ev["type"] != "mcp_elicit_complete" || ev["sessionId"] != "s1" || ev["elicitationId"] != "el-42" || ev["serverName"] != "linear" {
			t.Fatalf("event = %v, want typed mcp_elicit_complete", ev)
		}
	})
}

// 无浏览器消费的内部/面板/驱动专用通知直接静默丢弃，不得广播也不得落入 ext_notification。
func TestDroppedXaiNotificationsDoNotBroadcast(t *testing.T) {
	dropped := []string{
		"x.ai/config_changed",
		"x.ai/settings/update",
		"x.ai/fs_notify",
		"x.ai/fs/index",
		"x.ai/fs/index/delta",
		"x.ai/search/content/status",
		"x.ai/search/fuzzy/status",
		"x.ai/git/worktree/status",
		"x.ai/terminal/pty/notification",
		"x.ai/leader/version_mismatch",
		"x.ai/leader_reconnected",
		"x.ai/scheduled_task_inject_prompt",
		"x.ai/session/updates/chunk",
		"x.ai/session/setup",
	}
	for _, method := range dropped {
		t.Run(method, func(t *testing.T) {
			b := NewBridge(GrokConfig{Bin: "/nonexistent/grok"})
			ch, unsub := b.Subscribe()
			defer unsub()
			b.handleXaiNotification(method, map[string]any{"sessionId": "s1", "payload": "x"})
			select {
			case ev := <-ch:
				t.Fatalf("unexpected event for dropped notification %s: %v", method, ev)
			case <-time.After(40 * time.Millisecond):
			}
		})
	}
}

// 真正未知的 x.ai 方法仍走 ext_notification 兜底（default 分支保留）。
func TestUnknownXaiNotificationStillExtNotification(t *testing.T) {
	b := NewBridge(GrokConfig{Bin: "/nonexistent/grok"})
	ch, unsub := b.Subscribe()
	defer unsub()
	params := map[string]any{"sessionId": "s1"}
	b.handleXaiNotification("x.ai/definitely_not_a_method", params)
	ev := <-ch
	if ev["type"] != "ext_notification" || ev["method"] != "x.ai/definitely_not_a_method" {
		t.Fatalf("event = %v, want ext_notification passthrough", ev)
	}
	if ev["sessionId"] != "s1" {
		t.Errorf("sessionId = %v, want s1", ev["sessionId"])
	}
}

// ── Part 2: sessionUpdate kind 语义化（x.ai 载体） ──────────────────

// x.ai/session_notification 载体：modeled kind 只发 typed（无 generic）；
// params._meta 非空时保全进 typed 事件的 meta 字段。
func TestXaiSessionNotificationKindDispatch(t *testing.T) {
	b := NewBridge(GrokConfig{Bin: "/nonexistent/grok"})
	ch, unsub := b.Subscribe()
	defer unsub()
	update := map[string]any{
		"sessionUpdate":     "subagent_progress",
		"subagent_id":       "sa-1",
		"parent_session_id": "s1",
		"child_session_id":  "s2",
		"duration_ms":       float64(1200),
		"turn_count":        float64(3),
	}
	params := map[string]any{
		"sessionId": "s1",
		"update":    update,
		"_meta":     map[string]any{"eventId": "evt-42"},
	}
	b.handleXaiNotification("x.ai/session_notification", params)
	var sawTyped bool
	var events []Event
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		select {
		case ev := <-ch:
			events = append(events, ev)
			switch ev["type"] {
			case "session_notification":
				t.Errorf("unexpected generic session_notification for modeled kind: %v", ev)
			case "subagent_progress":
				sawTyped = true
				if !reflect.DeepEqual(ev["update"], update) {
					t.Errorf("typed update = %v, want the update verbatim", ev["update"])
				}
				if ev["sessionId"] != "s1" {
					t.Errorf("typed sessionId = %v, want s1", ev["sessionId"])
				}
				// `_meta`（eventId 等）保全进 typed 事件 meta 字段。
				meta, _ := ev["meta"].(map[string]any)
				if meta["eventId"] != "evt-42" {
					t.Errorf("typed meta = %v, want eventId preserved", ev["meta"])
				}
			}
		case <-time.After(20 * time.Millisecond):
		}
	}
	if !sawTyped {
		t.Errorf("no typed subagent_progress event")
	}
}

// x.ai standalone 任务与调度通道与 session/update 统一使用 {type, update, sessionId} 形状。
func TestXaiStandaloneTaskKindsUnifiedUpdateShape(t *testing.T) {
	for _, c := range []struct{ method, want string }{
		{"x.ai/task_backgrounded", "task_backgrounded"},
		{"x.ai/task_completed", "task_completed"},
		{"x.ai/monitor_event", "monitor_event"},
		{"x.ai/scheduled_task_fired", "scheduled_task_fired"},
	} {
		t.Run(c.method, func(t *testing.T) {
			b := NewBridge(GrokConfig{Bin: "/nonexistent/grok"})
			ch, unsub := b.Subscribe()
			defer unsub()
			params := map[string]any{"sessionId": "s1", "task_id": "t-1"}
			b.handleXaiNotification(c.method, params)
			ev := <-ch
			if ev["type"] != c.want {
				t.Fatalf("event type = %v, want %s", ev["type"], c.want)
			}
			wantUpdate := map[string]any{"sessionUpdate": c.want, "sessionId": "s1", "task_id": "t-1"}
			if !reflect.DeepEqual(ev["update"], wantUpdate) {
				t.Errorf("update = %v, want %v", ev["update"], wantUpdate)
			}
			if _, hasParams := ev["params"]; hasParams {
				t.Errorf("unexpected params field on unified update event: %v", ev)
			}
			if ev["sessionId"] != "s1" {
				t.Errorf("sessionId = %v, want s1", ev["sessionId"])
			}
		})
	}
}

// 未建模 kind（compaction_checkpoint / rewind_marker / unknown 及未来
// 任何新 kind）：只发 generic session_notification（前向兼容载体），
// 不新增 typed 事件。
func TestUnmodeledKindGenericOnly(t *testing.T) {
	for _, kind := range []string{
		"compaction_checkpoint", "rewind_marker", "unknown", "future_kind_alpha",
		// A raw SessionUpdate cannot synthesize a control or a stream event.
		"client_request", "done", "chunk",
	} {
		t.Run(kind, func(t *testing.T) {
			b := NewBridge(GrokConfig{Bin: "/nonexistent/grok"})
			ch, unsub := b.Subscribe()
			defer unsub()
			update := map[string]any{"sessionUpdate": kind, "some": "payload"}
			b.handleSessionUpdate(map[string]any{"sessionId": "s1", "update": update})
			ev := <-ch
			if ev["type"] != "session_notification" {
				t.Fatalf("event type = %v, want session_notification", ev["type"])
			}
			if ev["method"] != "session/update" {
				t.Errorf("generic method = %v, want session/update", ev["method"])
			}
			params, _ := ev["params"].(map[string]any)
			if !reflect.DeepEqual(params, map[string]any{"update": update}) {
				t.Errorf("generic params = %v, want the update forwarded verbatim", params)
			}
			if ev["sessionId"] != "s1" {
				t.Errorf("generic sessionId = %v, want s1", ev["sessionId"])
			}
			// 只发 generic：不得再有第二个事件。
			select {
			case extra := <-ch:
				t.Fatalf("unexpected extra event: %v", extra)
			case <-time.After(50 * time.Millisecond):
			}
		})
	}
}

// x.ai 载体未建模 kind：只发 generic（method 原样、params 含 `_meta`
// 保全），无 typed 事件。
func TestXaiUnmodeledKindGenericOnly(t *testing.T) {
	b := NewBridge(GrokConfig{Bin: "/nonexistent/grok"})
	ch, unsub := b.Subscribe()
	defer unsub()
	update := map[string]any{"sessionUpdate": "future_kind_x", "some": "payload"}
	params := map[string]any{
		"sessionId": "s1",
		"update":    update,
		"_meta":     map[string]any{"eventId": "evt-7"},
	}
	b.handleXaiNotification("x.ai/session_notification", params)
	ev := <-ch
	if ev["type"] != "session_notification" || ev["method"] != "x.ai/session_notification" {
		t.Fatalf("event = %v, want generic x.ai/session_notification", ev)
	}
	if !reflect.DeepEqual(ev["params"], params) {
		t.Errorf("generic params = %v, want full original params (含 _meta)", ev["params"])
	}
	if ev["sessionId"] != "s1" {
		t.Errorf("generic sessionId = %v, want s1", ev["sessionId"])
	}
	// 只发 generic：不得再有第二个事件。
	select {
	case extra := <-ch:
		t.Fatalf("unexpected extra event: %v", extra)
	case <-time.After(50 * time.Millisecond):
	}
}
