package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/acp"
	"github.com/AgentsHarness/capri-host/internal/config"
)

func writeFakeSession(t *testing.T, grokHome, cwd, sessionID string, lines []string) {
	t.Helper()
	dir := filepath.Join(grokHome, "sessions", acp.EncodeCwdDirname(cwd), sessionID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	var sb strings.Builder
	for _, l := range lines {
		sb.WriteString(l)
		sb.WriteByte('\n')
	}
	if err := os.WriteFile(filepath.Join(dir, "updates.jsonl"), []byte(sb.String()), 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestSessionRunningTasksEndpoint verifies POST /api/session-running-tasks
// end to end (no agent boot needed — pure file scan + open-fd probe).
func TestSessionRunningTasksEndpoint(t *testing.T) {
	home := t.TempDir()
	freshLog := filepath.Join(home, "sessions", acp.EncodeCwdDirname("/Users/dev/ccwork"), "sess-1", "terminal", "held.log")
	if err := os.MkdirAll(filepath.Dir(freshLog), 0700); err != nil {
		t.Fatal(err)
	}
	held, err := os.OpenFile(freshLog, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	upd, _ := json.Marshal(map[string]any{
		"timestamp": 100,
		"method":    "session/update",
		"params": map[string]any{
			"sessionId": "sess-1",
			"update": map[string]any{
				"sessionUpdate": "task_backgrounded",
				"task_id":       "t-1",
				"command":       "npm run dev",
				"output_file":   freshLog,
			},
		},
	})
	writeFakeSession(t, home, "/Users/dev/ccwork", "sess-1", []string{string(upd)})

	b := acp.NewBridge(acp.GrokConfig{Bin: "grok", HostID: "h", HostName: "host", GrokHome: home})
	s := New(config.Config{Port: 0, GrokBin: "grok"}, b)

	req := httptest.NewRequest("POST", "http://127.0.0.1:8765/api/session-running-tasks",
		strings.NewReader(`{"sessionId":"sess-1","cwd":"/Users/dev/ccwork"}`))
	rec := httptest.NewRecorder()
	s.http.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	var out struct {
		OK       bool `json:"ok"`
		Detached any  `json:"detached"`
		Events   []struct {
			Kind    string `json:"kind"`
			TaskID  string `json:"taskId"`
			Command string `json:"command"`
			Running bool   `json:"running"`
			PID     int    `json:"pid"`
		} `json:"events"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if !out.OK || len(out.Events) != 1 {
		t.Fatalf("resp = %s", rec.Body.String())
	}
	ev := out.Events[0]
	if ev.Kind != "task_backgrounded" || ev.TaskID != "t-1" || ev.Command != "npm run dev" || !ev.Running {
		t.Fatalf("event = %+v", ev)
	}
	// The probe attributes the holder, so the frontend can name the pid in
	// its detached-process hint.
	if ev.PID != os.Getpid() {
		t.Fatalf("event pid = %d, want %d", ev.PID, os.Getpid())
	}
	// No session is active in this bridge, so nothing may be labelled
	// detached — the frontend would otherwise distrust its own tasks.
	if arr, ok := out.Detached.([]any); !ok || len(arr) != 0 {
		t.Fatalf("detached = %v, want empty list", out.Detached)
	}

	// Unknown session → empty events, still ok.
	req2 := httptest.NewRequest("POST", "http://127.0.0.1:8765/api/session-running-tasks",
		strings.NewReader(`{"sessionId":"nope","cwd":"/Users/dev/ccwork"}`))
	rec2 := httptest.NewRecorder()
	s.http.Handler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK || !strings.Contains(rec2.Body.String(), `"events":[]`) {
		t.Fatalf("missing session: %d %s", rec2.Code, rec2.Body.String())
	}

	// Missing cwd → 400.
	req3 := httptest.NewRequest("POST", "http://127.0.0.1:8765/api/session-running-tasks", strings.NewReader(`{}`))
	rec3 := httptest.NewRecorder()
	s.http.Handler.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusBadRequest {
		t.Fatalf("bad body status = %d", rec3.Code)
	}
}

// TestTaskKillSourcePassthrough covers the three things /api/task-kill must
// get right about `source` (the agent's TaskKillSource — it decides whether
// the model is woken with a "killed by the user" note for this task):
// forward it verbatim, omit it when the client sent none, and refuse a value
// the agent's serde would reject outright (that would fail the kill itself).
func TestTaskKillSourcePassthrough(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		// wantSource is the source key expected on the wire; absent means it
		// must not be sent at all.
		wantSource string
		status     int
	}{
		{"silent teardown forwarded", `{"taskId":"t-1","source":"teardown"}`, "teardown", http.StatusOK},
		{"explicit clientUi forwarded", `{"taskId":"t-1","source":"clientUi"}`, "clientUi", http.StatusOK},
		{"omitted stays omitted", `{"taskId":"t-1"}`, "", http.StatusOK},
		{"unknown source rejected", `{"taskId":"t-1","source":"ModelTool"}`, "", http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recordPath := filepath.Join(t.TempDir(), "requests.jsonl")
			t.Setenv(ACPHostFakeAgentRecordRequests, recordPath)
			s, _ := newFakeAgentServer(t)
			createActiveSession(t, s)

			rec := postJSON(t, s, "/api/task-kill", tc.body)
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d, body=%s", rec.Code, tc.status, rec.Body.String())
			}
			params := killRequestSentToAgent(t, recordPath)
			if tc.status != http.StatusOK {
				if params != nil {
					t.Errorf("rejected request must never reach the agent, saw %v", params)
				}
				return
			}
			if params == nil {
				t.Fatal("kill never reached the agent")
			}
			source, present := params["source"]
			if tc.wantSource == "" {
				if present {
					t.Errorf("agent saw source=%v, want the key omitted", source)
				}
				return
			}
			if source != tc.wantSource {
				t.Errorf("agent saw source=%v, want %q", source, tc.wantSource)
			}
		})
	}
}

// killRequestSentToAgent returns the params of the first _x.ai/task/kill the
// host forwarded, or nil when no kill went out at all.
func killRequestSentToAgent(t *testing.T, recordPath string) map[string]any {
	t.Helper()
	for _, line := range readRecordedRequests(t, recordPath) {
		if line["method"] != "_x.ai/task/kill" {
			continue
		}
		params, ok := line["params"].(map[string]any)
		if !ok {
			t.Fatalf("_x.ai/task/kill carried no params: %v", line)
		}
		return params
	}
	return nil
}
