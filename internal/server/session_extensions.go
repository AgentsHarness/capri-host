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
	registered := make(map[string]bool, len(actions))
	for _, action := range actions {
		id, _, _ := strings.Cut(action.Capability, ".")
		path := capri.ExtensionPrefix + id + "/" + action.Name
		mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
			s.handleSessionExtension(w, r, action, false)
		})
		if old := legacyExtensionPaths[path]; old != "" {
			registered[old] = true
			mux.HandleFunc("POST "+old, func(w http.ResponseWriter, r *http.Request) {
				s.handleSessionExtension(w, r, action, true)
			})
		}
	}
	// Preserve the unsupported-capability response for older clients even
	// on hosts that have no adapter for a previously built-in operation.
	for old := range extensionPaths {
		if !registered[old] && (old == "/api/recap" || strings.HasPrefix(old, "/api/memory-")) {
			mux.HandleFunc("POST "+old, func(w http.ResponseWriter, _ *http.Request) {
				writeProtocolError(w, protocol.ErrUnsupported)
			})
		}
	}
}

func (s *Server) handleSessionExtension(w http.ResponseWriter, r *http.Request, action protocol.Extension, legacy bool) {
	defer r.Body.Close()
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 5<<20))
	if legacy && len(raw) == 0 {
		raw = []byte("{}")
	}
	var target extensionTarget
	if err != nil || json.Unmarshal(raw, &target) != nil || target.normalize() != nil {
		writeProtocolError(w, protocol.ErrInvalid)
		return
	}
	if target.ID == "" {
		if !legacy {
			writeProtocolError(w, protocol.ErrInvalid)
			return
		}
		if s.grok != nil {
			target.ID = s.grok.ActiveSessionID()
		}
	}
	var result any
	if runner, ok := s.bridge.(interface {
		RunSessionExtension(context.Context, capri.Target, string, protocol.Extension, json.RawMessage) (any, error)
	}); ok {
		result, err = runner.RunSessionExtension(r.Context(), capri.Target{SessionID: target.ID, Cwd: target.Cwd}, target.Runtime, action, raw)
	} else {
		// A legacy embedder may have passed the ACP Bridge directly.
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
