package server

import (
	"context"
	"net/http"

	"github.com/AgentsHarness/capri-host/internal/grokapi"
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
	if err != nil {
		writeAgentError(w, "runtime/models", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "models": models})
}

type permBody struct {
	RequestID string `json:"requestId"`
	OptionID  string `json:"optionId"`
	Cancelled bool   `json:"cancelled"`
	// Scope and FollowupMessage are optional and forwarded to the agent
	// via the ACP response `_meta` (bash command scope / reject followup),
	// aligned with the TUI's permission dispatch.
	Scope           *grokapi.PermissionScope `json:"scope,omitempty"`
	FollowupMessage string                   `json:"followupMessage,omitempty"`
}

func (s *Server) handlePermission(w http.ResponseWriter, r *http.Request) {
	var body permBody
	if err := readJSON(r, &body); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if body.RequestID == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 requestId"})
		return
	}
	if err := s.grok.RespondPermissionWithMeta(body.RequestID, body.OptionID, body.Cancelled, body.Scope, body.FollowupMessage); err != nil {
		writeJSON(w, 404, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (s *Server) handleClientResponse(w http.ResponseWriter, r *http.Request) {
	var body capri.ClientResponse
	if err := readJSON(r, &body); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if body.RequestID == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 requestId"})
		return
	}
	if err := s.bridge.RespondClientRequest(body.RequestID, body.Result, body.Error); err != nil {
		if writeProtocolError(w, err) {
			return
		}
		writeJSON(w, 404, map[string]any{"ok": false, "error": err.Error()})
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
	}
	writeJSON(w, 200, out)
}

type modeBody struct {
	ModeID    string `json:"modeId"`
	SessionID string `json:"sessionId,omitempty"`
}

func (s *Server) handleSetMode(w http.ResponseWriter, r *http.Request) {
	var body modeBody
	if err := readJSON(r, &body); err != nil || body.ModeID == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 modeId"})
		return
	}
	// Permission modes ride the x.ai/yolo_mode_changed notification (the
	// agent's ask/auto/always-approve channel, TUI parity) — session/set_mode
	// only understands the session-mode ids and would silently no-op on
	// normal/auto/always-approve. Session-mode ids keep the legacy path.
	switch body.ModeID {
	case "normal", "auto", "always-approve", "always_approve", "yolo":
		if _, err := s.grok.SetPermissionMode(r.Context(), body.ModeID); err != nil {
			writeAgentError(w, "set-permission-mode", err)
			return
		}
		writeJSON(w, 200, map[string]any{"ok": true})
		return
	}
	res, err := s.grok.SetMode(r.Context(), body.SessionID, body.ModeID)
	if err != nil {
		writeAgentError(w, "session/set-mode", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": res})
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

type setConfigOptionBody struct {
	SessionID string `json:"sessionId,omitempty"`
	ConfigID  string `json:"configId"`
	Value     string `json:"value"`
}

// handleSetConfigOption — POST /api/session/config-option {sessionId?, configId, value}
// 调用官方 ACP session/set_config_option 端点。支持 configId="model" 或 "reasoning_effort"。
func (s *Server) handleSetConfigOption(w http.ResponseWriter, r *http.Request) {
	var body setConfigOptionBody
	if err := readJSON(r, &body); err != nil || body.ConfigID == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 configId"})
		return
	}
	res, err := s.grok.SetConfigOption(r.Context(), body.SessionID, body.ConfigID, body.Value)
	if err != nil {
		writeAgentError(w, "session/set_config_option", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": res})
}
