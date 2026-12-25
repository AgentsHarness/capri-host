package server

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type sessionRunner interface {
	protocol.SessionExtensions
	RunSessionExtension(context.Context, capri.Target, string, protocol.Extension, json.RawMessage) (any, error)
}

type catalogRunner interface {
	ResolveCatalogExtension(sessionID, runtimeID, actionName string) (protocol.Extension, error)
	RunCatalogExtension(context.Context, capri.Target, string, string, json.RawMessage) (any, error)
}

func (s *Server) registerSessionExtensions(mux *http.ServeMux) {
	runner, ok := s.bridge.(sessionRunner)
	if !ok {
		return
	}
	catalog, hasCatalog := s.bridge.(catalogRunner)
	seenCatalog := make(map[string]bool)
	for _, action := range runner.SessionExtensions() {
		if strings.HasPrefix(action.Capability, "catalog.") {
			if !hasCatalog {
				continue
			}
			actionName := action.Name
			if seenCatalog[actionName] {
				continue
			}
			seenCatalog[actionName] = true
			path := capri.CatalogPrefix + actionName
			mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
				req, err := readExtensionRequest(w, r)
				if err != nil || (req.SessionID == "" && req.RuntimeID == "") {
					writeProtocolError(w, protocol.ErrInvalid)
					return
				}
				resolved, err := catalog.ResolveCatalogExtension(req.SessionID, req.RuntimeID, actionName)
				if err != nil {
					writeAgentError(w, actionName, err)
					return
				}
				if resolved.WorkspaceWrite && !s.extensionWriteAllowed(w, req, resolved.GitSyncActions) {
					return
				}
				result, err := catalog.RunCatalogExtension(r.Context(), req.Target, req.RuntimeID, actionName, req.Body)
				if err != nil {
					writeAgentError(w, actionName, err)
					return
				}
				writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": result})
			})
			continue
		}
		id, _, _ := strings.Cut(action.Capability, ".")
		path := capri.ExtensionPrefix + id + "/" + action.Name
		mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
			req, err := readExtensionRequest(w, r)
			if err != nil || req.SessionID == "" {
				writeProtocolError(w, protocol.ErrInvalid)
				return
			}
			if action.WorkspaceWrite && !s.extensionWriteAllowed(w, req, action.GitSyncActions) {
				return
			}
			result, err := runner.RunSessionExtension(r.Context(), req.Target, req.RuntimeID, action, req.Body)
			if err != nil {
				writeAgentError(w, action.Name, err)
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": result})
		})
	}
}
