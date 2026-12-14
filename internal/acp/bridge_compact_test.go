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
