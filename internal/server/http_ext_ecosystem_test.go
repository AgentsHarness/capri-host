package server

import (
	"testing"
)

func TestExtSkillsSubagentEndpoints(t *testing.T) {
	s, _ := newFakeAgentServer(t)
	createActiveSession(t, s)

	cases := []struct {
		path string
		body string
	}{
		{"/api/skills/list", `{}`},
		{"/api/skills/reset", `{"cwd":"/ws"}`},
		{"/api/skills/config", `{"cwd":"/ws"}`},
		{"/api/subagent/get", `{"subagentId":"sub-1","block":true,"timeoutMs":5000}`},
	}
	for _, c := range cases {
		rec := postJSON(t, s, c.path, c.body)
		wantOK(t, rec)
	}
}
