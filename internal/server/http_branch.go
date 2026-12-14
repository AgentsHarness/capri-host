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
	Branch(context.Context, capri.BranchRequest) (map[string]any, error)
}

func (s *Server) registerBranchRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST "+capri.CompactPath, s.handleSessionCompact)
	mux.HandleFunc("POST "+capri.BranchPath, s.handleSessionBranch)
	mux.HandleFunc("POST "+capri.RewindPath, s.handleSessionRewind)
	mux.HandleFunc("POST "+capri.WorktreeResumePath, s.handleWorktreeResumeSession)
}

func (s *Server) handleSessionCompact(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID    string `json:"sessionId"`
		Instructions string `json:"customInstructions"`
		Note         string `json:"note"`
	}
	if readJSON(r, &body) != nil {
		writeProtocolError(w, protocol.ErrInvalid)
		return
	}
	if r.URL.Path == "/api/compact" {
		body.Instructions = body.Note
		if body.SessionID == "" {
			body.SessionID = s.grok.ActiveSessionID()
			if body.SessionID == "" {
				writeProtocolError(w, protocol.ErrNotFound)
				return
			}
		}
	}
	if strings.TrimSpace(body.SessionID) == "" {
		writeProtocolError(w, protocol.ErrInvalid)
		return
	}
	controller, ok := s.bridge.(sessionCompactor)
	if !ok {
		writeProtocolError(w, protocol.ErrUnsupported)
		return
	}
	result, err := controller.CompactSession(context.WithoutCancel(r.Context()), body.SessionID, body.Instructions)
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
	if body.Action == "clone" || body.Action == "fork" {
		ctx = context.WithoutCancel(ctx)
	}
	result, err := controller.Branch(ctx, body)
	if err != nil {
		writeAgentError(w, "session/branch", err)
		return
	}
	switch body.Action {
	case "tree":
		nodes, _ := result["tree"].([]any)
		leaf, _ := result["leafId"].(string)
		rows := branchTreeRows(nodes, leaf, result["canFork"] == true)
		result = map[string]any{"tree": rows, "leafId": leaf}
	case "list":
		raw, _ := result["messages"].([]any)
		messages := make([]capri.BranchMessage, 0, len(raw))
		for _, v := range raw {
			row, _ := v.(map[string]any)
			id, _ := row["entryId"].(string)
			text, _ := row["text"].(string)
			if id != "" {
				messages = append(messages, capri.BranchMessage{EntryID: id, Text: branchPreview(text)})
			}
		}
		result = map[string]any{"messages": messages}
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
	case "list":
	case "preview", "execute":
		files := req.Mode == capri.FilesOnly || req.Mode == capri.ConversationAndFiles
		if req.EntryID == "" || !files && req.Mode != capri.ConversationOnly || req.Action == "preview" && !files || req.Action == "execute" && (!req.Confirmed || files && req.PreviewID == "") {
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
	if req.Action == "execute" {
		ctx = context.WithoutCancel(ctx)
	}
	result, err := controller.Rewind(ctx, req)
	if err != nil {
		writeAgentError(w, "session/rewind", err)
		return
	}
	if req.Action == "list" && len(result.Points) == 0 {
		writeJSON(w, 200, map[string]any{"ok": true, "result": map[string]any{"points": []any{}}})
		return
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
