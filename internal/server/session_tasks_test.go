package server

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/acp"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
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

// The activity snapshot reports open native task logs even when the
// associated session is not loaded in the running agent.
func TestActivityReportsStoredRunningTasks(t *testing.T) {
	s, _, home := nativeHistoryServer(t)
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

	rec := postJSON(t, s, capri.ActivityPath, `{"sessionId":"sess-1","cwd":"/Users/dev/ccwork"}`)
	var out struct{ Result capri.Activity }
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || rec.Code != 200 || len(out.Result.Probe.Items) != 1 {
		t.Fatalf("activity = %d %s", rec.Code, rec.Body)
	}
	item := out.Result.Probe.Items[0]
	if item.TaskID != "t-1" || item.Command != "npm run dev" || item.PID != os.Getpid() || out.Result.Detached != nil {
		t.Fatalf("unexpected task attribution: %+v", out.Result)
	}
	if rec := postJSON(t, s, capri.ActivityPath, `{"sessionId":"nope","cwd":"/Users/dev/ccwork"}`); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown session: %d %s", rec.Code, rec.Body)
	}
	if rec := postJSON(t, s, capri.ActivityPath, `{}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("missing target: %d %s", rec.Code, rec.Body)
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
		{"silent teardown forwarded", `{"sessionId":"sess-new","taskId":"t-1","source":"teardown"}`, "teardown", http.StatusOK},
		{"explicit clientUi forwarded", `{"sessionId":"sess-new","taskId":"t-1","source":"clientUi"}`, "clientUi", http.StatusOK},
		{"omitted stays omitted", `{"sessionId":"sess-new","taskId":"t-1"}`, "", http.StatusOK},
		{"unknown source rejected", `{"sessionId":"sess-new","taskId":"t-1","source":"ModelTool"}`, "", http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recordPath := filepath.Join(t.TempDir(), "requests.jsonl")
			t.Setenv(ACPHostFakeAgentRecordRequests, recordPath)
			t.Setenv(ACPHostFakeAgentTasks, `[{"taskId":"t-1","sessionId":"sess-new","running":true}]`)
			s, _, dir := nativeHistoryServer(t)
			createActiveSessionIn(t, s, dir, "grok")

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
			var out struct{ Result capri.TaskKillResult }
			if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || out.Result != (capri.TaskKillResult{TaskID: "t-1", Outcome: "killed"}) {
				t.Fatalf("unexpected task kill envelope: %s", rec.Body)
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
