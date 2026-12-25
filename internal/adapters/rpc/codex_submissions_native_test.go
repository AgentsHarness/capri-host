package rpc_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestNativeCodexPrediction(t *testing.T) {
	driver, dir := nativeRPCDriver(t, "codex")
	var calls atomic.Int32
	metadata := make(chan map[string]any, 1)
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Upgrade") != "" {
			w.WriteHeader(http.StatusUpgradeRequired)
			return
		}
		if r.URL.Path != "/v1/responses" {
			http.NotFound(w, r)
			return
		}
		n := calls.Add(1)
		if n == 1 {
			controlResponse(w, n, "I fixed the issue. Shall I run the tests?")
			return
		}
		body, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(body), "suggestion") || !strings.Contains(string(body), "Fix the issue") {
			t.Error("sample is missing the prediction schema or source conversation")
		}
		var meta map[string]any
		if err := json.Unmarshal([]byte(r.Header.Get("X-Codex-Turn-Metadata")), &meta); err != nil {
			t.Error(err)
		}
		if n == 2 {
			metadata <- meta
		}
		controlResponse(w, n, `{"suggestion":"Run the tests"}`)
	}))
	t.Cleanup(mock.Close)
	// Exercise the built-in OpenAI provider against a loopback Responses endpoint.
	config := fmt.Sprintf(`model = "gpt-5.4"
openai_base_url = %q
check_for_update_on_startup = false
[analytics]
enabled = false
`, mock.URL+"/v1")
	if err := os.WriteFile(filepath.Join(dir, "config.toml"), []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "auth.json"), []byte(`{"OPENAI_API_KEY":"test"}`), 0600); err != nil {
		t.Fatal(err)
	}
	f := newExtensionFixture(t, driver, t.TempDir())
	events, unsubscribe := f.host.Subscribe()
	defer unsubscribe()
	if _, _, err := f.host.PromptWithOpts(f.ctx, f.target.SessionID, []capri.ContentBlock{{"type": "text", "text": "Fix the issue"}}, capri.PromptOpts{}); err != nil {
		t.Fatal(err)
	}
	var source string
	timeout := time.After(10 * time.Second)
	for {
		select {
		case event := <-events:
			switch event["type"] {
			case "error":
				t.Fatal(event)
			case "turn_completed":
				source, _ = event["predictionTurnId"].(string)
				if source == "" {
					t.Fatal(event)
				}
				body := fmt.Sprintf(`{"action":"prediction","sourceTurnId":%q}`, source)
				f.call("turns/manage", body)
				f.call("turns/manage", body)
			case "follow_ups":
				params := event["params"].(map[string]any)
				if event["sessionId"] != f.target.SessionID || params["sourceTurnId"] != source ||
					params["prediction"] != "Run the tests" || calls.Load() != 2 || f.host.SessionStateOf(f.target.SessionID).Busy {
					t.Fatalf("prediction %v after %d requests", event, calls.Load())
				}
				meta := <-metadata
				if meta["thread_source"] != "composer_predictions" || meta["turn_trigger"] != "composer_predictions" ||
					meta["prediction_trigger"] != "live" || meta["prediction_source_turn_id"] != source ||
					meta["prediction_source_thread_id"] == nil || meta["prediction_source_thread_id"] != meta["forked_from_thread_id"] {
					t.Fatalf("incorrect prediction metadata: %v", meta)
				}
				restored, err := f.host.ResumeSession(f.ctx, f.target.SessionID, f.target.Cwd)
				if err != nil || restored["predictionTurnId"] != source {
					t.Fatalf("missing prediction on resume: %v %v", restored, err)
				}
				body := fmt.Sprintf(`{"action":"prediction","sourceTurnId":%q,"generationTrigger":"catch_up"}`, source)
				cached := f.call("turns/manage", body).(map[string]any)
				if cached["sourceTurnId"] != source || cached["prediction"] != "Run the tests" || calls.Load() != 2 {
					t.Fatalf("unexpected cached prediction: %v", cached)
				}
				return
			}
		case <-timeout:
			t.Fatalf("missing prediction for %q after %d requests", source, calls.Load())
		}
	}
}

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
