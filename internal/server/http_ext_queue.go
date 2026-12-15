package server

import (
	"net/http"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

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
	queue, ok := s.bridge.(protocol.QueueController)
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
}

func (s *Server) handleInterject(w http.ResponseWriter, r *http.Request) {
	var body struct {
		capri.QueueRequest
		Text string `json:"text"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.Text == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 text"})
		return
	}
	if !s.allowQueue(w, body.QueueRequest, capri.Interject) {
		return
	}
	controller, ok := s.bridge.(protocol.Interjector)
	if !ok {
		writeProtocolError(w, protocol.ErrUnsupported)
		return
	}
	result, err := controller.Interject(r.Context(), body.QueueRequest, body.Text)
	if err != nil {
		writeAgentError(w, capri.InterjectPath, err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": result})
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

func (s *Server) registerQueueRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST "+capri.QueuePath, s.handleQueueStatus)
	mux.HandleFunc("POST "+capri.InterjectPath, s.handleInterject)
	for path, action := range map[string]string{
		capri.QueueRemovePath: "remove", capri.QueueClearPath: "clear", capri.QueueReorderPath: "reorder",
		capri.QueueEditPath: "edit", capri.QueueInterjectPath: "interject", capri.QueueHoldEditPath: "hold_edit",
		capri.QueueReleaseEditPath: "release_edit",
	} {
		mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
			s.queueNotify(w, r, action)
		})
	}
}
