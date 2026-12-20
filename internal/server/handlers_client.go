package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (s *Server) handleRuntimeModels(w http.ResponseWriter, r *http.Request) {
	manager, ok := s.bridge.(runtimeCatalog)
	if !ok {
		http.NotFound(w, r)
		return
	}
	var body capri.RuntimeModelsRequest
	if !readBody(w, r, &body) {
		return
	}
	models, err := manager.RuntimeModels(r.Context(), body.RuntimeID, body.SessionID)
	recordRuntimeRead(w, body.RuntimeID, err)
	if err != nil {
		writeAgentError(w, "runtime/models", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "models": models})
}

func (s *Server) handleClientResponse(w http.ResponseWriter, r *http.Request) {
	var body capri.ClientResponse
	defer r.Body.Close()
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 5<<20))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&body) != nil || decoder.Decode(new(any)) != io.EOF || !body.ValidEnvelope() {
		writeProtocolError(w, protocol.ErrInvalid)
		return
	}
	if err := s.bridge.RespondInteraction(body); err != nil {
		writeAgentError(w, "client-response", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (s *Server) handleSession(w http.ResponseWriter, r *http.Request) {
	var sc capri.SessionConfig
	if err := readJSON(r, &sc); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	var sid string
	var err error
	var selection capri.ModelResult
	if manager, ok := s.bridge.(interface {
		CreateWithModel(context.Context, capri.SessionConfig) (string, capri.ModelResult, error)
	}); ok {
		sid, selection, err = manager.CreateWithModel(r.Context(), sc)
	} else {
		sid, err = s.bridge.CreateSession(r.Context(), sc)
	}
	if err != nil {
		writeAgentError(w, "session/new", err)
		return
	}
	out := map[string]any{"ok": true, "sessionId": sid}
	if selection.Models != nil {
		out["models"] = selection.Models
	}
	if selection.Warning != "" {
		out["warning"] = selection.Warning
	}
	if state := s.bridge.SessionStateOf(sid); state != nil && state.RuntimeID != "" {
		out["runtimeId"], out["cwd"] = state.RuntimeID, state.Cwd
		if state.RuntimeMode != nil {
			out["modes"] = state.RuntimeMode
		}
	}
	writeJSON(w, 200, out)
}

func (s *Server) handleSetModel(w http.ResponseWriter, r *http.Request) {
	var body capri.SetModelRequest
	if err := readJSON(r, &body); err != nil || body.ModelID == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 modelId"})
		return
	}
	if body.SessionID == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 sessionId"})
		return
	}
	var selection capri.ModelResult
	var err error
	if manager, ok := s.bridge.(interface {
		SelectModel(context.Context, capri.SetModelRequest) (capri.ModelResult, error)
	}); ok {
		selection, err = manager.SelectModel(r.Context(), body)
	} else {
		selection.Warning, err = s.bridge.SetModel(r.Context(), body.SessionID, body.ModelID, body.ReasoningEffort, body.ContextWindow)
	}
	if err != nil {
		writeAgentError(w, "session/set-model", err)
		return
	}
	// warning：模型已切换但档位未生效（非致命）。HTTP 仍 200，靠 body 里的
	// warning 让前端弹 toast 并回滚 caption 上的档位，而不是静默显示成功。
	out := map[string]any{"ok": true}
	if selection.Models != nil {
		out["models"] = selection.Models
	}
	if selection.Warning != "" {
		out["warning"] = selection.Warning
	}
	writeJSON(w, 200, out)
}
