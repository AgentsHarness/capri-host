package server

import (
	"context"
	"net/http"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (s *Server) handleActivity(w http.ResponseWriter, r *http.Request) {
	var req capri.ActivityRequest
	if !readBody(w, r, &req) {
		return
	}
	if req.SessionID == "" {
		writeProtocolError(w, protocol.ErrInvalid)
		return
	}
	service, ok := s.bridge.(interface {
		SessionActivity(context.Context, capri.ActivityRequest) (capri.Activity, error)
	})
	if !ok {
		writeProtocolError(w, protocol.ErrUnsupported)
		return
	}
	result, err := service.SessionActivity(r.Context(), req)
	if err != nil {
		writeAgentError(w, capri.ActivityPath, err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": result})
}

// The runtime manager resolves the actual source. Only legacy embedders
// wrapping a bare ACP Bridge take the old extension path below.
func (s *Server) activityAction(w http.ResponseWriter, r *http.Request, req capri.ActivityRequest, action string) bool {
	service, ok := s.bridge.(interface {
		ActivityAction(context.Context, capri.ActivityRequest, string) (any, error)
	})
	if !ok {
		if s.grok == nil {
			writeProtocolError(w, protocol.ErrUnsupported)
			return true
		}
		return false
	}
	result, err := service.ActivityAction(r.Context(), req, action)
	if err != nil {
		writeAgentError(w, action, err)
		return true
	}
	key := "result"
	if action == capri.TaskOutput {
		key = "task"
	}
	writeJSON(w, 200, map[string]any{"ok": true, key: result})
	return true
}
