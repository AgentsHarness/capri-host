package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// wantOK asserts a 200 {ok:true} response.
func wantOK(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	m := decodeBody(t, rec)
	if ok, _ := m["ok"].(bool); !ok {
		t.Fatalf("body = %s, want ok:true", rec.Body.String())
	}
	return m
}

func TestAgentRestartEndpoint(t *testing.T) {
	s, _ := newFakeAgentServer(t)
	sid := createActiveSession(t, s)

	rec := postJSON(t, s, capri.GrokRestartPath, `{}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("agent-restart status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	rec2 := postJSON(t, s, "/api/session-updates", `{"sessionId":"`+sid+`","cwd":"/ws"}`)
	if rec2.Code != http.StatusOK {
		t.Fatalf("session-updates after restart status = %d, want 200 (body=%s)", rec2.Code, rec2.Body.String())
	}
}

func TestExtValidation(t *testing.T) {
	s, _ := newFakeAgentServer(t)

	cases := []struct {
		path string
		body string
	}{
		{"/api/session-summaries/workspace-list-recent", `{}`}, // 缺 limit
		{"/api/git/worktree/resume-session", `{}`},             // 缺 sourceCwd
		{"/api/terminal/background", `{}`},                     // 缺 terminalId
		{capri.GrokFSReadFilePath, `{}`},                       // 缺 path
	}
	for _, c := range cases {
		rec := postJSON(t, s, c.path, c.body)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s: status = %d, want 400 (body=%s)", c.path, rec.Code, rec.Body.String())
		}
	}
}

func TestExtErrorDegradation(t *testing.T) {
	t.Setenv(ACPHostFakeAgentErrorMethod, "_x.ai/btw")
	s, _ := newFakeAgentServer(t)
	id := createActiveSession(t, s)

	rec := postJSON(t, s, capri.GrokBtwPath, fmt.Sprintf(`{"sessionId":%q,"question":"hi"}`, id))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	m := decodeBody(t, rec)
	if ok, _ := m["ok"].(bool); ok {
		t.Fatalf("body = %s, want ok:false on agent error", rec.Body.String())
	}
	if m["error"] == nil {
		t.Fatalf("body = %s, want error message", rec.Body.String())
	}
}

func recordedParams(t *testing.T, s *Server, recordPath, path, body, method string) map[string]any {
	t.Helper()
	rec := postJSON(t, s, path, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("%s status = %d, body=%s", path, rec.Code, rec.Body.String())
	}
	req := findRequest(t, readRecordedRequests(t, recordPath), method)
	params, _ := req["params"].(map[string]any)
	return params
}

func TestFixedExtensionMethods(t *testing.T) {
	recordPath := filepath.Join(t.TempDir(), "requests.jsonl")
	t.Setenv(ACPHostFakeAgentRecordRequests, recordPath)
	s, _ := newFakeAgentServer(t)
	createActiveSession(t, s)

	const input = `{"path":"/ws/file","limit":3}`
	want := map[string]any{"path": "/ws/file", "limit": float64(3)}
	got := recordedParams(t, s, recordPath, capri.GrokFSReadFilePath, input, "_x.ai/fs/read_file")
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s params = %v, want %v", capri.GrokFSReadFilePath, got, want)
	}
}

func TestExtWireKeys(t *testing.T) {
	recordPath := filepath.Join(t.TempDir(), "requests.jsonl")
	t.Setenv(ACPHostFakeAgentRecordRequests, recordPath)

	worktreeServer, _ := newFakeAgentServer(t)
	worktreeCwd := t.TempDir()
	wantOK(t, postJSON(t, worktreeServer, "/api/session", fmt.Sprintf(`{"cwd":%q}`, worktreeCwd)))
	params := recordedParams(t, worktreeServer, recordPath, "/api/git/worktree/resume-session", fmt.Sprintf(`{"sessionId":"sess-new","sourceCwd":%q,"restoreCode":true,"gitRef":"main"}`, worktreeCwd), "_x.ai/git/worktree/resume_session")
	want := map[string]any{"sessionId": "sess-new", "sourceCwd": worktreeCwd, "restoreCode": true, "gitRef": "main"}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("worktree/resume_session params = %v, want %v", params, want)
	}

	activityServer, _, dir := nativeHistoryServer(t)
	createActiveSessionIn(t, activityServer, dir, "grok")
	params = recordedParams(t, activityServer, recordPath, capri.TerminalBackgroundPath, `{"sessionId":"sess-new","terminalId":"t-1"}`, "_x.ai/terminal/background")
	want = map[string]any{"sessionId": "sess-new", "terminalId": "t-1"}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("terminal/background params = %v, want %v", params, want)
	}
}

func readRecordedLines(t *testing.T, path string) []map[string]any {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(path)
		if err == nil && strings.TrimSpace(string(data)) != "" {
			var out []map[string]any
			for _, ln := range strings.Split(strings.TrimSpace(string(data)), "\n") {
				var m map[string]any
				if json.Unmarshal([]byte(ln), &m) == nil {
					out = append(out, m)
				}
			}
			return out
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("fake agent never recorded a line in %s", path)
	return nil
}
