package server

import (
	"context"
	"net/http"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

type sessionCompactor interface {
	CompactSession(context.Context, string, string) (map[string]any, error)
}

type sessionBrancher interface {
	BranchSession(context.Context, string, string, string) (map[string]any, error)
}

func (s *Server) registerBranchRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/session/compact", s.handleSessionCompact)
	mux.HandleFunc("POST /api/session/branch", s.handleSessionBranch)
}

func (s *Server) handleSessionCompact(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID    string `json:"sessionId"`
		Instructions string `json:"customInstructions"`
	}
	if readJSON(r, &body) != nil || strings.TrimSpace(body.SessionID) == "" {
		writeProtocolError(w, protocol.ErrInvalid)
		return
	}
	controller, ok := s.bridge.(sessionCompactor)
	if !ok {
		writeProtocolError(w, protocol.ErrUnsupported)
		return
	}
	result, err := controller.CompactSession(r.Context(), body.SessionID, body.Instructions)
	if err != nil {
		writeAgentError(w, "session/compact", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": result})
}

func (s *Server) handleSessionBranch(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID string `json:"sessionId"`
		Action    string `json:"action"`
		EntryID   string `json:"entryId"`
	}
	if readJSON(r, &body) != nil || strings.TrimSpace(body.SessionID) == "" {
		writeProtocolError(w, protocol.ErrInvalid)
		return
	}
	controller, ok := s.bridge.(sessionBrancher)
	if !ok {
		writeProtocolError(w, protocol.ErrUnsupported)
		return
	}
	result, err := controller.BranchSession(r.Context(), body.SessionID, body.Action, body.EntryID)
	if err != nil {
		writeAgentError(w, "session/branch", err)
		return
	}
	if body.Action == "tree" {
		nodes, _ := result["tree"].([]any)
		leaf, _ := result["leafId"].(string)
		result = map[string]any{"tree": branchTreeRows(nodes, leaf), "leafId": leaf}
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": result})
}
