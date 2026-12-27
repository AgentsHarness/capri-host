package acp

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func TestManualCompactRestoresUnloadedActor(t *testing.T) {
	b, w := readyBridge()
	b.sessions["s1"].unloaded = true
	done := make(chan error, 1)
	go func() {
		_, err := b.CompactSession(t.Context(), "s1", "")
		done <- err
	}()
	resolveNext(t, b, w, map[string]any{"sessionId": "s1"})
	resolveNext(t, b, w, map[string]any{})
	if err := <-done; err != nil || b.sessions["s1"].unloaded || b.SessionStateOf("s1").Busy {
		t.Fatal(err, b.SessionStateOf("s1"))
	}
	if method, params := lastRequestParams(t, w); method != "_x.ai/compact_conversation" || params["sessionId"] != "s1" {
		t.Fatal(method, params)
	}
}

func TestManualCompactNativeLifecycle(t *testing.T) {
	for _, outcome := range []string{"completed", "cancelled", "failed", "exit"} {
		t.Run(outcome, func(t *testing.T) {
			b, w := readyBridge()
			ch, unsubscribe := b.Subscribe()
			defer unsubscribe()
			done := make(chan error, 1)
			go func() {
				_, err := b.CompactSession(t.Context(), "s1", "")
				done <- err
			}()
			deadline := time.Now().Add(3 * time.Second)
			for w.last() == nil && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if w.last() == nil || !b.SessionStateOf("s1").Compacting {
				t.Fatal("missing active compaction")
			}
			id := w.last()["id"]
			for _, call := range []func() (map[string]any, error){
				func() (map[string]any, error) { return b.CompactSession(t.Context(), "s1", "") },
				func() (map[string]any, error) { return b.CloseSession(t.Context(), "s1") },
				func() (map[string]any, error) { return b.SessionDelete(t.Context(), "s1") },
			} {
				if _, err := call(); !errors.Is(err, protocol.ErrBusy) {
					t.Fatal(err)
				}
			}
			if res, err := b.LoadSession(t.Context(), "s1", ""); err != nil || res["compacting"] != true {
				t.Fatal(res, err)
			}
			end := map[string]any{"sessionId": "s1", "update": map[string]any{"sessionUpdate": "auto_compact_completed", "tokens_after": 12}}
			switch outcome {
			case "exit":
				b.resetRoster("process-exit")
			case "completed":
				b.handleSessionUpdate(map[string]any{"sessionId": "s1", "update": map[string]any{"sessionUpdate": "usage_update", "used": 15, "size": 900}})
				b.handleSessionUpdate(end)
				b.handleSessionUpdate(end)
				resolveNext(t, b, w, map[string]any{})
			default:
				if outcome == "cancelled" {
					b.Cancel("s1")
					if w.last()["method"] != "session/cancel" {
						t.Fatal(w.last())
					}
				}
				b.onAgentMessage(map[string]any{"id": id, "error": map[string]any{"message": "rejected", "data": map[string]any{"kind": "compact_" + outcome}}})
			}
			err := <-done
			if (err == nil) != (outcome == "completed") || errors.Is(err, protocol.ErrConflict) != (outcome == "cancelled") {
				t.Fatal(err)
			}
			if outcome == "completed" {
				b.handleXaiNotification("x.ai/session_notification", end) // delayed duplicate
				if window := b.SessionStateOf("s1").Context; window == nil || window.Used == nil || *window.Used != 12 || window.Size != 900 {
					t.Fatal(window)
				}
			}
			if s := b.SessionStateOf("s1"); s != nil && (s.Busy || s.Compacting) {
				t.Fatal(s)
			}
			var events []string
			for len(ch) > 0 {
				kind := (<-ch)["type"].(string)
				if kind != "sessions_changed" && kind != "ready" {
					events = append(events, kind)
				}
			}
			want := "auto_compact_started,"
			if outcome == "completed" {
				want += "usage,"
			}
			if outcome == "exit" {
				outcome = "failed"
			}
			if strings.Join(events, ",") != want+"auto_compact_"+outcome {
				t.Fatal(events)
			}
		})
	}
}

func TestCancelTurnClearsQueueRunningPromptForCompact(t *testing.T) {
	b, w := readyBridge()
	done := make(chan error, 1)
	go func() {
		_, _, err := b.PromptWithOpts(t.Context(), "s1", []ContentBlock{{kType: "text", kText: "stream"}}, PromptOpts{})
		done <- err
	}()
	deadline := time.Now().Add(3 * time.Second)
	for (w.last() == nil || w.last()["method"] != "session/prompt") && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	promptID := w.last()["id"]

	// Real Grok emits x.ai/queue/changed with runningPromptId at turn start,
	// and omits a trailing empty queue/changed when the turn is cancelled.
	b.handleXaiNotification("x.ai/queue/changed", map[string]any{
		"sessionId":       "s1",
		"entries":         []any{},
		"runningPromptId": "grok-uuid-1",
		"runningText":     "stream",
		"runningKind":     "prompt",
	})
	b.handleSessionUpdate(map[string]any{
		"sessionId": "s1",
		"update": map[string]any{
			"sessionUpdate": "agent_message_chunk",
			"content":       map[string]any{"type": "text", "text": "partial"},
		},
	})

	b.Cancel("s1")
	b.handleXaiNotification("x.ai/session_notification", map[string]any{
		"sessionId": "s1",
		"update": map[string]any{
			"sessionUpdate": "turn_completed",
			"prompt_id":     "grok-uuid-1",
			"stop_reason":   "cancelled",
		},
	})
	b.handleXaiNotification("x.ai/session/prompt_complete", map[string]any{
		"sessionId":  "s1",
		"promptId":   "grok-uuid-1",
		"stopReason": "cancelled",
	})
	b.onAgentMessage(map[string]any{
		"id": promptID,
		"result": map[string]any{
			"stopReason": "cancelled",
			"_meta":      map[string]any{"promptId": "grok-uuid-1"},
		},
	})
	if err := <-done; err != nil {
		t.Fatalf("PromptWithOpts err = %v", err)
	}
	if s := b.SessionStateOf("s1"); s == nil || s.Busy {
		t.Fatalf("expected idle session after cancel, got %+v", s)
	}
	if snap := b.QueueStatus("s1"); snap["runningPromptId"] != nil {
		t.Fatalf("expected stale runningPromptId cleared after cancel, got %v", snap)
	}

	compactDone := make(chan error, 1)
	go func() {
		_, err := b.CompactSession(t.Context(), "s1", "")
		compactDone <- err
	}()
	resolveNext(t, b, w, map[string]any{})
	if err := <-compactDone; err != nil {
		t.Fatalf("CompactSession after cancelled turn failed: %v", err)
	}
}

func TestCancelTurnPreservesQueuedEntriesAndNewerRunningPrompt(t *testing.T) {
	b, w := readyBridge()
	b.handleXaiNotification("x.ai/queue/changed", map[string]any{
		"sessionId":       "s1",
		"entries":         []any{map[string]any{"id": "p2", "version": float64(0)}},
		"runningPromptId": "p1",
		"runningText":     "first",
	})
	b.handleXaiNotification("x.ai/session_notification", map[string]any{
		"sessionId": "s1",
		"update": map[string]any{
			"sessionUpdate": "turn_completed",
			"prompt_id":     "p1",
			"stop_reason":   "cancelled",
		},
	})
	// Queued entry p2 must remain so compact still rejects while work is queued.
	if _, err := b.CompactSession(t.Context(), "s1", ""); !errors.Is(err, protocol.ErrBusy) {
		t.Fatalf("CompactSession with queued entry = %v, want ErrBusy", err)
	}

	// p2 starts running; a late prompt_complete for p1 must not clear p2.
	b.handleXaiNotification("x.ai/queue/changed", map[string]any{
		"sessionId":       "s1",
		"entries":         []any{},
		"runningPromptId": "p2",
		"runningText":     "second",
	})
	b.handleXaiNotification("x.ai/session/prompt_complete", map[string]any{
		"sessionId":  "s1",
		"promptId":   "p1",
		"stopReason": "cancelled",
	})
	if snap := b.QueueStatus("s1"); snap["runningPromptId"] != "p2" {
		t.Fatalf("late p1 completion cleared newer p2: %v", snap)
	}
	if _, err := b.CompactSession(t.Context(), "s1", ""); !errors.Is(err, protocol.ErrBusy) {
		t.Fatalf("CompactSession while p2 running = %v, want ErrBusy", err)
	}

	// Cancelling p2 clears the queue so compact proceeds cleanly.
	b.handleXaiNotification("x.ai/session_notification", map[string]any{
		"sessionId": "s1",
		"update": map[string]any{
			"sessionUpdate": "turn_completed",
			"prompt_id":     "p2",
			"stop_reason":   "cancelled",
		},
	})
	compactDone := make(chan error, 1)
	go func() {
		_, err := b.CompactSession(t.Context(), "s1", "")
		compactDone <- err
	}()
	resolveNext(t, b, w, map[string]any{})
	if err := <-compactDone; err != nil {
		t.Fatalf("CompactSession after p2 cancelled failed: %v", err)
	}
}
