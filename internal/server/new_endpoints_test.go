package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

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

func TestSessionEndpointsRequireTarget(t *testing.T) {
	s, b := newFakeAgentServer(t)
	id := createActiveSession(t, s)
	for _, path := range []string{capri.CancelPath, capri.InfoPath, capri.DetailsPath, capri.UsagePath, capri.RenamePath, capri.TaskKillPath, capri.TerminalBackgroundPath} {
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

func TestSubagentMessageRequiresActivityService(t *testing.T) {
	s, _ := newFakeAgentServer(t)
	sid := createActiveSession(t, s)

	rec := postJSON(t, s, capri.SubagentMessagePath, `{"sessionId":"`+sid+`","agentAddress":"sa-123","text":"hello subagent"}`)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("/api/subagent/message status = %d, body=%s", rec.Code, rec.Body.String())
	}
}
