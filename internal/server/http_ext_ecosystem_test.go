package server

import (
	"testing"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestExtSkillsEndpoints(t *testing.T) {
	s, _ := newFakeAgentServer(t)
	createActiveSession(t, s)

	cases := []struct {
		path string
		body string
	}{
		{capri.GrokSkillsListPath, `{}`},
		{capri.GrokSkillsResetPath, `{"cwd":"/ws"}`},
		{capri.GrokSkillsConfigPath, `{"cwd":"/ws"}`},
	}
	for _, c := range cases {
		rec := postJSON(t, s, c.path, c.body)
		wantOK(t, rec)
	}
}
