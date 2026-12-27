package server

import (
	"path/filepath"
	"testing"
)

func TestInterjectHonorsExplicitSession(t *testing.T) {
	recordPath := filepath.Join(t.TempDir(), "requests.jsonl")
	t.Setenv(ACPHostFakeAgentRecordRequests, recordPath)
	s, _ := newFakeAgentServer(t)
	createActiveSession(t, s)
	for _, sid := range []string{"sess-B", "sess-new"} {
		rec := postJSON(t, s, "/api/session-resume", `{"sessionId":"`+sid+`","cwd":"/tmp"}`)
		if rec.Code != 200 {
			t.Fatalf("resume %s: %s", sid, rec.Body.String())
		}
	}
	params := recordedParams(t, s, recordPath, "/api/interject",
		`{"text":"only session B","sessionId":"sess-B"}`, "_x.ai/interject")
	if params["sessionId"] != "sess-B" {
		t.Fatalf("explicit session sess-B was lost; agent received %#v", params)
	}
	before := len(readRecordedRequests(t, recordPath))
	if rec := postJSON(t, s, "/api/interject", `{"text":"missing target"}`); rec.Code != 400 || len(readRecordedRequests(t, recordPath)) != before {
		t.Fatalf("unscoped interject: %d %s", rec.Code, rec.Body)
	}
	if rec := postJSON(t, s, "/api/interject", `{"sessionId":"sess-B"}`); rec.Code != 400 {
		t.Fatalf("empty interject text status = %d", rec.Code)
	}
}
