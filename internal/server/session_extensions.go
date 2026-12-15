package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Bind concrete operations once. The client can neither choose an RPC method
// nor route a session by naming a different runtime in its request.
func (s *Server) registerSessionExtensions(mux *http.ServeMux) {
	var actions []protocol.Extension
	if provider, ok := s.bridge.(protocol.SessionExtensions); ok {
		actions = provider.SessionExtensions()
	}
	for _, action := range actions {
		id, _, _ := strings.Cut(action.Capability, ".")
		path := capri.ExtensionPrefix + id + "/" + action.Name
		mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
			s.handleSessionExtension(w, r, action)
		})
	}
}

func (s *Server) handleSessionExtension(w http.ResponseWriter, r *http.Request, action protocol.Extension) {
	defer r.Body.Close()
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 5<<20))
	var target extensionTarget
	if err != nil || json.Unmarshal(raw, &target) != nil || target.ID == "" || target.normalize() != nil {
		writeProtocolError(w, protocol.ErrInvalid)
		return
	}
	var result any
	if runner, ok := s.bridge.(interface {
		RunSessionExtension(context.Context, capri.Target, string, protocol.Extension, json.RawMessage) (any, error)
	}); ok {
		result, err = runner.RunSessionExtension(r.Context(), capri.Target{SessionID: target.ID, Cwd: target.Cwd}, target.Runtime, action, raw)
	} else {
		if err := s.checkNativeTarget(target, action.Capability, action.Idle); err != nil {
			writeProtocolError(w, err)
			return
		}
		source := protocol.HistorySource{ID: target.ID, NativeID: target.ID, Cwd: target.Cwd}
		result, err = action.Run(r.Context(), source, raw)
	}
	if err != nil {
		writeAgentError(w, action.Name, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": result})
}
