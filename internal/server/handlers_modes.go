package server

import (
	"context"
	"net/http"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type runtimeModes interface {
	RuntimeModes(context.Context, capri.RuntimeModesRequest, *capri.ModePatch) (capri.RuntimeModes, error)
}

func (s *Server) handleRuntimeModes(w http.ResponseWriter, r *http.Request) {
	var req capri.RuntimeModesRequest
	if !readBody(w, r, &req) {
		return
	}
	s.serveModes(w, r, req, nil)
}

func (s *Server) handleSetRuntimeMode(w http.ResponseWriter, r *http.Request) {
	var req capri.SetRuntimeModeRequest
	if !readBody(w, r, &req) {
		return
	}
	s.serveModes(w, r, capri.RuntimeModesRequest{RuntimeID: req.RuntimeID, SessionID: req.SessionID}, &req.ModePatch)
}

func (s *Server) serveModes(w http.ResponseWriter, r *http.Request, req capri.RuntimeModesRequest, patch *capri.ModePatch) {
	driver, ok := s.bridge.(runtimeModes)
	if !ok {
		writeProtocolError(w, protocol.ErrUnsupported)
		return
	}
	state, err := driver.RuntimeModes(r.Context(), req, patch)
	if patch == nil {
		recordRuntimeRead(w, req.RuntimeID, err)
	}
	if err != nil {
		writeAgentError(w, "session/modes", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": state})
}
