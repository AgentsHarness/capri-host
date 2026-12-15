package server

import (
	"net/http"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// handleUsageReport aggregates native usage for the requested time range,
// optionally scoped to a workspace or a session within that workspace.
func (s *Server) handleUsageReport(w http.ResponseWriter, r *http.Request) {
	var body capri.ReportRequest
	if !readBody(w, r, &body) {
		return
	}
	if body.SessionID != "" && body.Cwd == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "指定会话时需要 cwd"})
		return
	}
	rep, err := s.bridge.UsageReport(r.Context(), body.Cwd, body.SessionID, body.From, body.To)
	if err != nil {
		if writeProtocolError(w, err) {
			return
		}
		writeJSON(w, 500, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": rep})
}

// registerUsageRoutes 注册本域路由（路由与实现同址）。
func (s *Server) registerUsageRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST "+capri.ReportPath, s.handleUsageReport)
}
