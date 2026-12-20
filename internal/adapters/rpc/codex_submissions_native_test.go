package rpc_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestNativeCodexSubmissionQueue(t *testing.T) {
	var calls atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	driver := controlDriver(t, "codex", func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		n := calls.Add(1)
		switch n {
		case 1:
			if !strings.Contains(string(raw), "first-input") {
				t.Error("missing first submission")
			}
			close(started)
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		case 2:
			if !strings.Contains(string(raw), "updated-input") || strings.Contains(string(raw), "removed-input") {
				t.Error("wrong follow-up")
			}
		default:
			t.Error("duplicate submission", n)
		}
		controlResponse(w, n, fmt.Sprintf("response-%d", n))
	})
	f := newExtensionFixture(t, driver, t.TempDir())
	events, unsubscribe := f.host.Subscribe()
	defer unsubscribe()
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	add := func(text string) string {
		t.Helper()
		result := f.call("submissions/manage", fmt.Sprintf(`{"action":"add","text":%q}`, text)).(map[string]any)
		return result["queuedSubmission"].(map[string]any)["id"].(string)
	}
	add("first-input")
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("idle submission did not start")
	}
	if !f.host.SessionStateOf(f.target.SessionID).Busy {
		t.Error("automatic turn not adopted by host")
	}
	removed := add("removed-input")
	updated := add("old-input")
	f.call("submissions/manage", fmt.Sprintf(`{"action":"update","queuedSubmissionId":%q,"text":"updated-input"}`, updated))
	f.call("submissions/manage", fmt.Sprintf(`{"action":"reorder","queuedSubmissionIds":[%q,%q]}`, updated, removed))
	queue := f.call("submissions/read", "{}").(map[string]any)["data"].([]any)
	if len(queue) != 2 || queue[0].(map[string]any)["id"] != updated || queue[1].(map[string]any)["id"] != removed {
		t.Fatalf("reordered queue: %v", queue)
	}
	f.call("submissions/manage", fmt.Sprintf(`{"action":"delete","queuedSubmissionId":%q}`, removed))
	close(release)
	var log strings.Builder
	var done int
	for done < 2 {
		select {
		case event := <-events:
			if event["sessionId"] != f.target.SessionID {
				continue
			}
			data, _ := json.Marshal(event)
			log.Write(data)
			switch event["type"] {
			case "done":
				done++
			case "error":
				t.Fatal(event)
			}
		case <-time.After(6 * time.Second):
			t.Fatalf("missing queue events: %.1500s", log.String())
		}
	}
	if calls.Load() != 2 || f.host.SessionStateOf(f.target.SessionID).Busy {
		t.Fatal("queue did not settle")
	}
	f.waitCodexRead()
	page, err := f.host.SessionUpdates(f.ctx, f.target.SessionID, f.target.Cwd)
	if err != nil {
		t.Fatal(err)
	}
	history, _ := json.Marshal(page.Updates)
	for _, line := range []string{"first-input", "response-1", "updated-input", "response-2"} {
		if strings.Count(string(history), line) != 1 {
			t.Fatalf("wrong turn history for %s: %.1500s", line, history)
		}
	}
}
