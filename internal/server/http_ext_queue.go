package server

import (
	"context"
	"net/http"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type managedQueue interface {
	ControlQueue(context.Context, string, protocol.QueueCommand) error
}

func (s *Server) allowQueue(w http.ResponseWriter, body capri.QueueRequest, key string) bool {
	if !s.requireTarget(w, body.SessionID) {
		return false
	}
	if owner, ok := s.bridge.(interface {
		QueueAccess(string, string, string, string) error
	}); ok {
		if err := owner.QueueAccess(body.SessionID, body.RuntimeID, body.Cwd, key); err != nil {
			writeAgentError(w, key, err)
			return false
		}
	} else if body.SessionID != "" && !s.bridge.HasSession(body.SessionID) {
		writeProtocolError(w, protocol.ErrNotFound)
		return false
	}
	return true
}

func (s *Server) queueNotify(w http.ResponseWriter, r *http.Request, action string) {
	var body capri.QueueRequest
	if !readBody(w, r, &body) {
		return
	}
	if action != "clear" && action != "reorder" && body.ID == "" || action == "edit" && strings.TrimSpace(body.NewText) == "" ||
		action == "reorder" && len(body.IDs) == 0 || body.ExpectedVersion != nil && *body.ExpectedVersion < 0 {
		writeProtocolError(w, protocol.ErrInvalid)
		return
	}
	command := protocol.QueueCommand{Action: action, ID: body.ID, NewText: body.NewText, IDs: body.IDs}
	if !s.allowQueue(w, body, command.Capability()) {
		return
	}
	if s.managed(body.SessionID) {
		queue, ok := s.bridge.(managedQueue)
		if !ok {
			writeProtocolError(w, protocol.ErrUnsupported)
			return
		}
		if body.ExpectedVersion != nil {
			command.ExpectedVersion = *body.ExpectedVersion
			command.CheckVersion = true
		}
		if err := queue.ControlQueue(r.Context(), body.SessionID, command); err != nil {
			writeAgentError(w, action, err)
			return
		}
		writeJSON(w, 200, map[string]any{"ok": true})
		return
	}
	if s.grok == nil {
		writeProtocolError(w, protocol.ErrUnsupported)
		return
	}
	params := map[string]any{"sessionId": body.SessionID}
	switch action {
	case "reorder":
		params["orderedIds"] = body.IDs
	case "edit", "remove", "interject":
		params["id"] = body.ID
		if body.ExpectedVersion != nil {
			params["expectedVersion"] = *body.ExpectedVersion
		}
		if action != "remove" && body.NewText != "" {
			params["newText"] = body.NewText
		}
	case "hold_edit", "release_edit":
		params["id"] = body.ID
	}
	method := "x.ai/queue/" + action
	res, err := s.grok.XaiNotify(r.Context(), method, params)
	if err != nil {
		writeAgentError(w, method, err)
		return
	}
	writeJSON(w, 200, res)
}

// Native notifications only acknowledge the write. A null snapshot means
// the process has not yet seen an authoritative queue_changed notification.
func (s *Server) handleQueueStatus(w http.ResponseWriter, r *http.Request) {
	var body capri.QueueRequest
	if !readBody(w, r, &body) {
		return
	}
	if body.SessionID == "" {
		writeProtocolError(w, protocol.ErrInvalid)
		return
	}
	if !s.allowQueue(w, body, "status") {
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "sessionId": body.SessionID, "queue": s.bridge.QueueStatus(body.SessionID)})
}

func (s *Server) registerExtQueueRoutes(mux *http.ServeMux) {
	for _, action := range []string{"remove", "clear", "reorder", "edit", "interject", "hold_edit", "release_edit"} {
		mux.HandleFunc("POST /api/queue/"+strings.ReplaceAll(action, "_", "-"), func(w http.ResponseWriter, r *http.Request) {
			s.queueNotify(w, r, action)
		})
	}
}
