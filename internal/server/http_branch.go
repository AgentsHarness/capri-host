package server

import (
	"context"
	"net/http"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type sessionCompactor interface {
	CompactSession(context.Context, string, string) (map[string]any, error)
}

type sessionBrancher interface {
	Branch(context.Context, capri.BranchRequest) (capri.BranchResult, error)
}

func (s *Server) registerBranchRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST "+capri.CompactPath, s.handleSessionCompact)
	mux.HandleFunc("POST "+capri.BranchPath, s.handleSessionBranch)
	mux.HandleFunc("POST "+capri.RewindPath, s.handleSessionRewind)
	mux.HandleFunc("POST "+capri.WorktreeResumePath, s.handleWorktreeResumeSession)
}

func (s *Server) handleSessionCompact(w http.ResponseWriter, r *http.Request) {
	var body capri.CompactRequest
	if readJSON(r, &body) != nil || strings.TrimSpace(body.SessionID) == "" {
		writeProtocolError(w, protocol.ErrInvalid)
		return
	}
	controller, ok := s.bridge.(sessionCompactor)
	if !ok {
		writeProtocolError(w, protocol.ErrUnsupported)
		return
	}
	result, err := controller.CompactSession(context.WithoutCancel(r.Context()), body.SessionID, body.CustomInstructions)
	if err != nil {
		writeAgentError(w, "session/compact", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": result})
}

func (s *Server) handleSessionBranch(w http.ResponseWriter, r *http.Request) {
	var body capri.BranchRequest
	if readJSON(r, &body) != nil || strings.TrimSpace(body.SessionID) == "" {
		writeProtocolError(w, protocol.ErrInvalid)
		return
	}
	controller, ok := s.bridge.(sessionBrancher)
	if !ok {
		writeProtocolError(w, protocol.ErrUnsupported)
		return
	}
	ctx := r.Context()
	if body.Action == capri.BranchActionClone || body.Action == capri.BranchActionFork {
		ctx = context.WithoutCancel(ctx)
	}
	result, err := controller.Branch(ctx, body)
	if err != nil {
		writeAgentError(w, "session/branch", err)
		return
	}
	switch body.Action {
	case capri.BranchActionList:
		if result.Messages == nil {
			result.Messages = []capri.BranchMessage{}
		}
	case capri.BranchActionTree:
		if result.Tree == nil {
			result.Tree = []capri.BranchNode{}
		}
		if result.LeafID == nil {
			result.LeafID = new("")
		}
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": result})
}

func (s *Server) handleSessionRewind(w http.ResponseWriter, r *http.Request) {
	var req capri.RewindRequest
	if readJSON(r, &req) != nil || req.SessionID == "" || req.RuntimeID == "" || req.Cwd == "" {
		writeProtocolError(w, protocol.ErrInvalid)
		return
	}
	switch req.Action {
	case capri.RewindActionList:
	case capri.RewindActionPreview, capri.RewindActionExecute:
		files := req.Mode == capri.FilesOnly || req.Mode == capri.ConversationAndFiles
		if req.EntryID == "" || !files && req.Mode != capri.ConversationOnly ||
			req.Action == capri.RewindActionPreview && !files ||
			req.Action == capri.RewindActionExecute && (!req.Confirmed || files && req.PreviewID == "") {
			writeProtocolError(w, protocol.ErrInvalid)
			return
		}
		if files && !s.checkHistoryWorkspace(w, req.SessionID, req.Cwd) {
			return
		}
	default:
		writeProtocolError(w, protocol.ErrInvalid)
		return
	}
	controller, ok := s.bridge.(protocol.Rewinder)
	if !ok {
		writeProtocolError(w, protocol.ErrUnsupported)
		return
	}
	ctx := r.Context()
	if req.Action == capri.RewindActionExecute {
		ctx = context.WithoutCancel(ctx)
	}
	result, err := controller.Rewind(ctx, req)
	if err != nil {
		writeAgentError(w, "session/rewind", err)
		return
	}
	if req.Action == capri.RewindActionList && result.Points == nil {
		result.Points = []capri.RewindPoint{}
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": result})
}

func (s *Server) checkHistoryWorkspace(w http.ResponseWriter, id, cwd string) bool {
	if !s.workspaceWriteAllowed(w, false) {
		return false
	}
	if !s.workspaceCapabilities().GitWrite {
		writeProtocolError(w, protocol.ErrUnsupported)
		return false
	}
	root, err := s.openWorkspace(workspaceRequest{SessionID: id, Cwd: cwd})
	if err != nil {
		writeProtocolError(w, err)
		return false
	}
	root.Close()
	return true
}
