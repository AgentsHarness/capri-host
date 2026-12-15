package server

import (
	"net/http"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// handleTerminalBackground promotes a running command to a background task.
func (s *Server) handleTerminalBackground(w http.ResponseWriter, r *http.Request) {
	var body capri.ActivityRequest
	if !readBody(w, r, &body) {
		return
	}
	if body.TerminalID == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 terminalId"})
		return
	}
	s.activityAction(w, r, body, capri.TerminalBackground)
}

// Validate the source before forwarding it to the owning driver.
func (s *Server) handleTaskKill(w http.ResponseWriter, r *http.Request) {
	var body capri.ActivityRequest
	if err := readJSON(r, &body); err != nil || body.TaskID == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 taskId"})
		return
	}
	switch body.Source {
	case "", capri.TaskKillClientUI, capri.TaskKillTeardown:
	default:
		writeJSON(w, 400, map[string]any{"ok": false, "error": "source 只支持 clientUi / teardown"})
		return
	}
	s.activityAction(w, r, body, capri.TaskKill)
}

func (s *Server) handleTaskOutput(w http.ResponseWriter, r *http.Request) {
	var body capri.ActivityRequest
	if err := readJSON(r, &body); err != nil || body.TaskID == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 taskId"})
		return
	}
	s.activityAction(w, r, body, capri.TaskOutput)
}
