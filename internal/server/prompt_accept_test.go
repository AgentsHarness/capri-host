package server

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/acp"
)

// prompt_accept_test.go — POST /api/prompt 受理即返回（async accept）的
// 失败面：回合级错误不再走 HTTP 响应，全部经 SSE error 事件送达。

// waitEvent drains ch until an event matching pred arrives, or fails the
// test on timeout.
func waitEvent(t *testing.T, ch chan acp.Event, pred func(acp.Event) bool) acp.Event {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev := <-ch:
			if pred(ev) {
				return ev
			}
		case <-deadline:
			t.Fatal("timed out waiting for a matching SSE event")
		}
	}
}

// agent 拒绝回合（RPCError）：HTTP 只回受理 {ok:true}，错误经 SSE error
// 事件（sessionId + source=agent）送达——前端据此渲染回合错误行。
func TestPromptAgentRejectionBroadcastsError(t *testing.T) {
	t.Setenv(ACPHostFakeAgentErrorMethod, "session/prompt")
	s, b := newFakeAgentServer(t)
	createActiveSession(t, s)
	ch, unsub := b.Subscribe()
	defer unsub()

	rec := postJSON(t, s, "/api/prompt", `{"sessionId":"sess-new","blocks":[{"type":"text","text":"hi"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/prompt status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if m := decodeBody(t, rec); m["ok"] != true {
		t.Fatalf("accepted body = %v, want ok:true", m)
	}
	ev := waitEvent(t, ch, func(ev acp.Event) bool { return ev["type"] == "error" })
	if sid, _ := ev["sessionId"].(string); sid != "sess-new" {
		t.Errorf("error sessionId = %v, want sess-new", ev["sessionId"])
	}
	if src, _ := ev["source"].(string); src != "agent" {
		t.Errorf("error source = %v, want agent", ev["source"])
	}
	msg, _ := ev["message"].(string)
	if !strings.Contains(msg, "method not found") {
		t.Errorf("error message = %v, want method-not-found text", ev["message"])
	}
}

func TestPromptRequiresExplicitSession(t *testing.T) {
	s, _ := newFakeAgentServer(t)
	createActiveSession(t, s)
	for body, status := range map[string]int{
		`{"blocks":[{"type":"text","text":"hi"}]}`:                       400,
		`{"sessionId":"missing","blocks":[{"type":"text","text":"hi"}]}`: 404,
	} {
		if rec := postJSON(t, s, "/api/prompt", body); rec.Code != status {
			t.Fatalf("%s: %d %s", body, rec.Code, rec.Body)
		}
	}
}

func TestPromptLargeImage(t *testing.T) {
	// A 4 MiB image already exceeds 5 MiB once encoded as base64.
	data := base64.StdEncoding.EncodeToString(make([]byte, 4<<20))
	for _, key := range []string{"", "image-prompt"} {
		t.Run("key="+key, func(t *testing.T) {
			s, _ := newFakeAgentServer(t)
			sid := createActiveSession(t, s)
			received := make(chan []acp.ContentBlock, 1)
			s.promptFn = func(_ context.Context, _ string, blocks []acp.ContentBlock) (string, error) {
				received <- blocks
				return "completed", nil
			}
			body := fmt.Sprintf(`{"sessionId":%q,"blocks":[{"type":"text","text":"check"},{"type":"image","mimeType":"image/png","data":"%s"}]}`, sid, data)
			req := idemRequest("POST", "http://127.0.0.1:8765/api/prompt", body, key, "")
			w := httptest.NewRecorder()
			s.Handler().ServeHTTP(w, req)
			if w.Code != http.StatusOK {
				t.Fatalf("status = %d, body=%s", w.Code, w.Body)
			}
			select {
			case blocks := <-received:
				if len(blocks) != 2 || blocks[0]["text"] != "check" || blocks[1]["data"] != data {
					t.Fatal("runtime did not receive the full prompt")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("prompt never started")
			}
		})
	}
}

func TestPromptTooLarge(t *testing.T) {
	s, _ := newFakeAgentServer(t)
	body := strings.Repeat(" ", maxRequestBody+1)
	for _, key := range []string{"", "oversize"} {
		req := idemRequest("POST", "http://127.0.0.1:8765/api/prompt", body, key, "")
		req.ContentLength = -1
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, req)
		if w.Code != http.StatusRequestEntityTooLarge || idemCodeOf(t, w) != idemCodeRequestTooLarge {
			t.Fatalf("key=%q: status = %d, body=%s", key, w.Code, w.Body)
		}
	}
}
