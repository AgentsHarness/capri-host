package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type providerRunner interface {
	protocol.ProviderExtensions
	RunProviderExtension(context.Context, protocol.ProviderAction, protocol.ExtensionRequest) (map[string]any, error)
}

func (s *Server) registerProviderExtensions(mux *http.ServeMux) {
	runner, ok := s.bridge.(providerRunner)
	if !ok {
		return
	}
	for _, action := range runner.ProviderExtensions() {
		method := http.MethodPost
		if action.Get {
			method = http.MethodGet
		}
		mux.HandleFunc(method+" "+action.Path, func(w http.ResponseWriter, r *http.Request) {
			req, err := readExtensionRequest(w, r)
			if err != nil || action.SessionRequired && req.SessionID == "" {
				writeProtocolError(w, protocol.ErrInvalid)
				return
			}
			if action.WorkspaceWrite && !s.extensionWriteAllowed(w, req, action.GitSyncActions) {
				return
			}
			req.WorkspaceReadOnly = s.cfg.WorkspaceReadOnly
			result, err := runner.RunProviderExtension(r.Context(), action, req)
			if err != nil {
				writeAgentError(w, action.Path, err)
				return
			}
			writeJSON(w, http.StatusOK, result)
		})
	}
}

func (s *Server) extensionWriteAllowed(w http.ResponseWriter, req protocol.ExtensionRequest, syncActions []string) bool {
	var selector struct{ Action string }
	if len(syncActions) > 0 && req.Decode(&selector) != nil {
		writeProtocolError(w, protocol.ErrInvalid)
		return false
	}
	return s.workspaceWriteAllowed(w, slices.Contains(syncActions, selector.Action))
}

func readExtensionRequest(w http.ResponseWriter, r *http.Request) (protocol.ExtensionRequest, error) {
	var req protocol.ExtensionRequest
	var target extensionTarget
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		q := r.URL.Query()
		for _, key := range capri.ExtensionTargetFields() {
			if len(q[key]) > 1 {
				return req, protocol.ErrInvalid
			}
		}
		target = extensionTarget{ID: q.Get("sessionId"), SnakeID: q.Get("session_id"), Runtime: q.Get("runtimeId"),
			Cwd: q.Get("cwd"), SourceID: q.Get("sourceSessionId"), SourceCwd: q.Get("sourceCwd")}
	} else {
		defer r.Body.Close()
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 5<<20))
		if err != nil {
			return req, protocol.ErrInvalid
		}
		if len(body) != 0 {
			var fields map[string]json.RawMessage
			if json.Unmarshal(body, &fields) != nil || fields == nil || json.Unmarshal(body, &target) != nil {
				return req, protocol.ErrInvalid
			}
			// Struct decoders fold key case, map decoders do not. Reject any
			// alternate spelling that could give a driver a different target.
			targetFields := append(capri.ExtensionTargetFields(), "newSessionId", "action")
			for name := range fields {
				for _, key := range targetFields {
					if name != key && strings.EqualFold(name, key) {
						return req, protocol.ErrInvalid
					}
				}
			}
		}
		req.Body = body
	}
	if err := target.normalize(); err != nil {
		return req, err
	}
	req.Target = capri.Target{SessionID: target.ID, Cwd: target.Cwd}
	req.RuntimeID = target.Runtime
	req.NewSessionID = target.NewID
	return req, nil
}

type extensionTarget struct {
	ID        string `json:"sessionId"`
	SnakeID   string `json:"session_id"`
	Runtime   string `json:"runtimeId"`
	Cwd       string `json:"cwd"`
	SourceCwd string `json:"sourceCwd"`
	SourceID  string `json:"sourceSessionId"`
	NewID     string `json:"newSessionId"`
}

func (t *extensionTarget) normalize() error {
	if t.SourceCwd != "" {
		if t.Cwd != "" && t.SourceCwd != t.Cwd {
			return protocol.ErrInvalid
		}
		t.Cwd = t.SourceCwd
	}
	if t.SnakeID != "" && t.ID != t.SnakeID || t.SourceID != "" && t.ID != t.SourceID {
		return protocol.ErrInvalid
	}
	return nil
}
