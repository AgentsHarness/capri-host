package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func decodeBody(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &m); err != nil {
		t.Fatalf("body is not JSON: %v (%s)", err, rec.Body.String())
	}
	return m
}

// ── POST /api/session-delete ────────────────────────────────────────

func TestSessionDeleteEndpoint(t *testing.T) {
	s, _ := newFakeAgentServer(t)

	// Explicit sessionId → 200 {ok:true}.
	rec := postJSON(t, s, "/api/session-delete", `{"sessionId":"sess-1","cwd":"/tmp"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if m := decodeBody(t, rec); m["ok"] != true {
		t.Fatalf("resp = %s, want ok:true", rec.Body.String())
	}

	// Malformed body → 400.
	rec3 := postJSON(t, s, "/api/session-delete", `{`)
	if rec3.Code != http.StatusBadRequest {
		t.Fatalf("bad-json status = %d, body=%s", rec3.Code, rec3.Body.String())
	}
}

func TestSessionEndpointsRequireTarget(t *testing.T) {
	s, b := newFakeAgentServer(t)
	id := createActiveSession(t, s)
	for _, path := range []string{capri.CancelPath, capri.DeletePath, capri.InfoPath, capri.DetailsPath, capri.UsagePath, capri.RenamePath, capri.TaskKillPath, capri.TerminalBackgroundPath} {
		if rec := postJSON(t, s, path, `{"title":"renamed","taskId":"1","terminalId":"1"}`); rec.Code != 400 || !b.HasSession(id) {
			t.Fatalf("unscoped %s: %d %s", path, rec.Code, rec.Body)
		}
	}
}

func TestSessionInfoEndpoint(t *testing.T) {
	s, _ := newFakeAgentServer(t)
	// Unknown explicit sessionId → 404 未知会话.
	rec := postJSON(t, s, capri.InfoPath, `{"sessionId":"nope"}`)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown-sid status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if m := decodeBody(t, rec); !strings.Contains(m["error"].(string), "未知会话") {
		t.Fatalf("resp = %s, want 未知会话", rec.Body.String())
	}

	sid := createActiveSession(t, s)
	rec = postJSON(t, s, capri.InfoPath, `{"sessionId":"`+sid+`"}`)
	info, _ := wantOK(t, rec)["session"].(map[string]any)
	if info["sessionId"] != sid {
		t.Fatalf("resp = %s, want session.sessionId = %s", rec.Body.String(), sid)
	}
}

// ── POST /api/extensions/grok/scheduler/delete ──────────────────────────────────────

func TestSchedulerDeleteEndpoint(t *testing.T) {
	s, _ := newFakeAgentServer(t)

	rec := postJSON(t, s, capri.GrokSchedulerDeletePath, `{"sessionId":"sess-1","taskId":"t-9"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if m := decodeBody(t, rec); m["ok"] != true {
		t.Fatalf("resp = %s, want ok:true", rec.Body.String())
	}

	// Missing taskId → 400.
	rec2 := postJSON(t, s, capri.GrokSchedulerDeletePath, `{"sessionId":"sess-1"}`)
	if rec2.Code != http.StatusBadRequest {
		t.Fatalf("missing-taskId status = %d, body=%s", rec2.Code, rec2.Body.String())
	}
}

// ── POST /api/shell ─────────────────────────────────────────────────

func TestShellEndpoint(t *testing.T) {
	s, _ := newFakeAgentServer(t)

	// Happy path: exit code 0, stdout captured, no stderr.
	rec := postJSON(t, s, "/api/shell", `{"command":"echo hello"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	m := decodeBody(t, rec)
	if m["ok"] != true || m["exitCode"] != float64(0) || m["stdout"] != "hello\n" ||
		m["stderr"] != "" || m["timedOut"] != false {
		t.Fatalf("resp = %s, want exitCode 0 stdout 'hello\\n'", rec.Body.String())
	}

	// Non-zero exit code is reported, not an HTTP error.
	rec2 := postJSON(t, s, "/api/shell", `{"command":"exit 3"}`)
	if rec2.Code != http.StatusOK {
		t.Fatalf("exit-3 status = %d, body=%s", rec2.Code, rec2.Body.String())
	}
	if m := decodeBody(t, rec2); m["exitCode"] != float64(3) || m["timedOut"] != false {
		t.Fatalf("resp = %s, want exitCode 3", rec2.Body.String())
	}

	// Empty command → 400.
	rec3 := postJSON(t, s, "/api/shell", `{"command":""}`)
	if rec3.Code != http.StatusBadRequest {
		t.Fatalf("empty-command status = %d, body=%s", rec3.Code, rec3.Body.String())
	}
	rec4 := postJSON(t, s, "/api/shell", `{"command":"   "}`)
	if rec4.Code != http.StatusBadRequest {
		t.Fatalf("whitespace-command status = %d, body=%s", rec4.Code, rec4.Body.String())
	}
}

// A command that outlives timeoutMs is killed and reported as timedOut.
func TestShellTimeout(t *testing.T) {
	s, _ := newFakeAgentServer(t)

	start := time.Now()
	rec := postJSON(t, s, "/api/shell", `{"command":"sleep 5","timeoutMs":300}`)
	elapsed := time.Since(start)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	m := decodeBody(t, rec)
	if m["timedOut"] != true {
		t.Fatalf("resp = %s, want timedOut:true", rec.Body.String())
	}
	if code, _ := m["exitCode"].(float64); code == 0 {
		t.Fatalf("resp = %s, want non-zero exitCode on timeout", rec.Body.String())
	}
	if elapsed > 5*time.Second {
		t.Fatalf("took %v — the command was not killed by the timeout", elapsed)
	}
}

// Shell cwd defaults to the active session's cwd when not provided.
func TestShellCwdDefaultsToActiveSession(t *testing.T) {
	s, _ := newFakeAgentServer(t)

	rec := postJSON(t, s, "/api/session", `{"cwd":"/tmp"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("session/new status = %d, body=%s", rec.Code, rec.Body.String())
	}

	rec2 := postJSON(t, s, "/api/shell", `{"command":"pwd"}`)
	if rec2.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec2.Code, rec2.Body.String())
	}
	if m := decodeBody(t, rec2); m["stdout"] != "/tmp\n" {
		t.Fatalf("resp = %s, want stdout '/tmp\\n' (active session cwd)", rec2.Body.String())
	}

	// Explicit cwd wins over the session cwd.
	rec3 := postJSON(t, s, "/api/shell", `{"command":"pwd","cwd":"/"}`)
	if rec3.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec3.Code, rec3.Body.String())
	}
	if m := decodeBody(t, rec3); m["stdout"] != "/\n" {
		t.Fatalf("resp = %s, want stdout '/\\n'", rec3.Body.String())
	}
}

func TestWorktreeMaintenanceEndpoints(t *testing.T) {
	s, _ := newFakeAgentServer(t)
	createActiveSession(t, s)

	rec := postJSON(t, s, capri.GrokGitWorktreeCleanArtifactsPath, `{"idOrPath":"wt-1"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/extensions/grok/git/worktree/clean-artifacts status = %d, body=%s", rec.Code, rec.Body.String())
	}

	rec = postJSON(t, s, capri.GrokGitWorktreeDetachPath, `{"idOrPath":"wt-1","allowCopy":true}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/extensions/grok/git/worktree/detach status = %d, body=%s", rec.Code, rec.Body.String())
	}

	rec = postJSON(t, s, capri.GrokGitWorktreeSalvagePath, `{"idOrPath":"wt-1","out":"/tmp/out"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/extensions/grok/git/worktree/salvage status = %d, body=%s", rec.Code, rec.Body.String())
	}
}

func TestSubagentMessageRequiresActivityService(t *testing.T) {
	s, _ := newFakeAgentServer(t)
	sid := createActiveSession(t, s)

	rec := postJSON(t, s, capri.SubagentMessagePath, `{"sessionId":"`+sid+`","agentAddress":"sa-123","text":"hello subagent"}`)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("/api/subagent/message status = %d, body=%s", rec.Code, rec.Body.String())
	}
}
