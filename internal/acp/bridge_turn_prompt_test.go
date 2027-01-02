package acp

import (
	"testing"
	"time"
)

func nextTurnCompleted(t *testing.T, ch <-chan Event) Event {
	t.Helper()
	deadline := time.After(time.Second)
	for {
		select {
		case ev := <-ch:
			if ev["type"] == "turn_completed" {
				return ev
			}
		case <-deadline:
			t.Fatal("timed out waiting for turn_completed")
		}
	}
}

func TestBridgeTurnCompletedCarriesPerTurnPromptText(t *testing.T) {
	b := NewBridge(GrokConfig{Bin: "/nonexistent/grok"})
	b.mu.Lock()
	s := &SessionState{SessionID: "s1", Cwd: "/repo"}
	b.sessions["s1"] = s
	s.putTurnPromptLocked("p1", "第一轮：分析登录超时", true)
	b.mu.Unlock()

	ch, unsub := b.Subscribe()
	defer unsub()

	// Echo of RPC-recorded prompt must not duplicate text.
	b.handleSessionUpdate(map[string]any{
		"sessionId": "s1",
		"_meta":     map[string]any{"promptId": "p1"},
		"update": map[string]any{
			"sessionUpdate": "user_message_chunk",
			"content":       map[string]any{"type": "text", "text": "第一轮：分析登录超时"},
		},
	})

	b.handleSessionUpdate(map[string]any{
		"sessionId": "s1",
		"update": map[string]any{
			"sessionUpdate": "turn_completed",
			"prompt_id":     "p1",
			"stop_reason":   "end_turn",
		},
	})
	ev1 := nextTurnCompleted(t, ch)
	if ev1["promptText"] != "第一轮：分析登录超时" {
		t.Fatalf("turn 1 event = %+v, want promptText=第一轮：分析登录超时", ev1)
	}

	// Turn 2 arrives purely via user_message_chunk (e.g. TUI/native queue) in two chunks.
	b.handleSessionUpdate(map[string]any{
		"sessionId": "s1",
		"_meta":     map[string]any{"promptId": "p2"},
		"update": map[string]any{
			"sessionUpdate": "user_message_chunk",
			"content":       map[string]any{"type": "text", "text": "第二轮：加上"},
		},
	})
	b.handleSessionUpdate(map[string]any{
		"sessionId": "s1",
		"_meta":     map[string]any{"promptId": "p2"},
		"update": map[string]any{
			"sessionUpdate": "user_message_chunk",
			"content":       map[string]any{"type": "text", "text": "浏览器通知开关"},
		},
	})
	// Hidden/system reminder must not overwrite the user prompt.
	b.handleSessionUpdate(map[string]any{
		"sessionId": "s1",
		"_meta":     map[string]any{"promptId": "p2"},
		"update": map[string]any{
			"sessionUpdate": "user_message_chunk",
			"_meta":         map[string]any{"hideFromScrollback": true},
			"content":       map[string]any{"type": "text", "text": "<system-reminder>internal</system-reminder>"},
		},
	})

	b.handleSessionUpdate(map[string]any{
		"sessionId": "s1",
		"update": map[string]any{
			"sessionUpdate": "turn_completed",
			"prompt_id":     "p2",
			"stop_reason":   "end_turn",
		},
	})
	ev2 := nextTurnCompleted(t, ch)
	if ev2["promptText"] != "第二轮：加上 浏览器通知开关" {
		t.Fatalf("turn 2 event = %+v, want combined turn 2 prompt", ev2)
	}

	// Unknown promptId must not leak Turn 2's prompt as Turn 3's prompt.
	b.handleSessionUpdate(map[string]any{
		"sessionId": "s1",
		"update": map[string]any{
			"sessionUpdate": "turn_completed",
			"prompt_id":     "p-unknown",
			"stop_reason":   "end_turn",
		},
	})
	ev3 := nextTurnCompleted(t, ch)
	if got, ok := ev3["promptText"]; ok && got != "" {
		t.Fatalf("unknown promptId leaked stale promptText: %v", got)
	}
}
