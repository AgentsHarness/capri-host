package server

import (
	"testing"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestExtCatalogEndpoints(t *testing.T) {
	s, _ := newFakeAgentServer(t)
	createActiveSession(t, s)

	cases := []struct {
		path string
		body string
	}{
		{capri.CatalogSkillsPath, `{"runtimeId":"grok"}`},
		{capri.CatalogHooksPath, `{"runtimeId":"grok"}`},
		{capri.CatalogWorkflowsPath, `{"runtimeId":"grok"}`},
	}
	for _, c := range cases {
		rec := postJSON(t, s, c.path, c.body)
		wantOK(t, rec)
	}
}
