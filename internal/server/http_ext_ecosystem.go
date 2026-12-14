package server

import (
	"net/http"
	"os"

	"github.com/AgentsHarness/capri-host/internal/grokapi"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (s *Server) bindSkillTarget(w http.ResponseWriter, target *capri.Target) bool {
	if target.SessionID == "" {
		return true // Older clients pass just cwd.
	}
	state := s.bridge.SessionStateOf(target.SessionID)
	if !matchesCwd(state, target.Cwd) || state.Cwd == "" {
		writeProtocolError(w, protocol.ErrNotFound)
		return false
	}
	target.Cwd = state.Cwd
	return true
}

func (s *Server) handleSkillsList(w http.ResponseWriter, r *http.Request) {
	var body capri.Target
	if !readBody(w, r, &body) || !s.bindSkillTarget(w, &body) {
		return
	}
	cwd := body.Cwd
	if cwd == "" {
		cwd = s.bridge.Snapshot().Cwd
	}
	if cwd == "" {
		if wd, err := os.Getwd(); err == nil {
			cwd = wd
		}
	}
	params := map[string]any{"cwd": cwd}
	if body.SessionID != "" {
		params["sessionId"] = body.SessionID
	}
	s.xaiCall(w, r, "x.ai/skills/list", params)
}

func (s *Server) handleSkillsToggle(w http.ResponseWriter, r *http.Request) {
	var body struct {
		capri.Target
		Name    string `json:"name"`
		Enabled *bool  `json:"enabled"`
	}
	if !readBody(w, r, &body) || !s.bindSkillTarget(w, &body.Target) {
		return
	}
	if body.Name == "" || body.Enabled == nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 name 和 enabled"})
		return
	}
	params := map[string]any{"name": body.Name, "enabled": *body.Enabled}
	if body.Cwd != "" {
		params["cwd"] = body.Cwd
	}
	s.xaiCall(w, r, "x.ai/skills/toggle", params)
}

// handleSkillsAdd — {path?, name?, cwd?}：grok 侧 SkillsAddRequest 要求必须有 path。
// 客户端如果只传 name，支持映射为 path；无 path 或 name 时返回 400。
func (s *Server) handleSkillsAdd(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Path string `json:"path"`
		Name string `json:"name"`
		Cwd  string `json:"cwd"`
	}
	if !readBody(w, r, &body) {
		return
	}
	pathVal := body.Path
	if pathVal == "" && body.Name != "" {
		pathVal = body.Name
	}
	if pathVal == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 path 或 name"})
		return
	}
	params := map[string]any{"path": pathVal}
	if body.Cwd != "" {
		params["cwd"] = body.Cwd
	}
	s.xaiCall(w, r, "x.ai/skills/add", params)
}

// handleSkillsRemove — {name}；grok 侧 SkillsRemoveRequest 的 wire 键为 path，
// 这里把 name 映射为 path。
func (s *Server) handleSkillsRemove(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name string `json:"name"`
		Cwd  string `json:"cwd"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.Name == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 name"})
		return
	}
	params := map[string]any{"path": body.Name}
	if body.Cwd != "" {
		params["cwd"] = body.Cwd
	}
	s.xaiCall(w, r, "x.ai/skills/remove", params)
}

func (s *Server) handleSkillsRefreshBaseline(w http.ResponseWriter, r *http.Request) {
	s.xaiCall(w, r, "x.ai/skills/refresh-baseline", map[string]any{})
}

func (s *Server) handleHooksList(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID string `json:"sessionId"`
	}
	if !readBody(w, r, &body) {
		return
	}
	s.xaiCall(w, r, "x.ai/hooks/list", sessionKey(grokapi.WireSessionID, body.SessionID))
}

func (s *Server) handleHooksAction(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID string `json:"sessionId"`
		Action    any    `json:"action"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.Action == nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 action"})
		return
	}
	params := sessionKey(grokapi.WireSessionID, body.SessionID)
	params["action"] = body.Action
	s.xaiCall(w, r, "x.ai/hooks/action", params)
}

func (s *Server) handleWorkflowsList(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID string `json:"sessionId"`
	}
	if !readBody(w, r, &body) {
		return
	}
	s.xaiCall(w, r, "x.ai/workflows/list", sessionKey(grokapi.WireSessionID, body.SessionID))
}

func (s *Server) handleCommandsList(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID string `json:"sessionId"`
	}
	if !readBody(w, r, &body) {
		return
	}
	s.xaiCall(w, r, "x.ai/commands/list", sessionKey(grokapi.WireSessionID, body.SessionID))
}

// ── 技能（x.ai/skills/reset、config）──────────────────────────────────

// handleSkillsReset — POST /api/skills/reset {cwd?} →
// x.ai/skills/reset（cwd 缺省 "."）。
func (s *Server) handleSkillsReset(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Cwd string `json:"cwd,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	params := map[string]any{}
	if body.Cwd != "" {
		params["cwd"] = body.Cwd
	}
	s.xaiCall(w, r, "x.ai/skills/reset", params)
}

// handleSkillsConfig — POST /api/skills/config {cwd?} →
// x.ai/skills/config（cwd 缺省 "."）。
func (s *Server) handleSkillsConfig(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Cwd string `json:"cwd,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	params := map[string]any{}
	if body.Cwd != "" {
		params["cwd"] = body.Cwd
	}
	s.xaiCall(w, r, "x.ai/skills/config", params)
}

// registerExtEcosystemRoutes 注册本域路由（路由与实现同址）。
func (s *Server) registerExtEcosystemRoutes(mux extensionRoutes) {
	mux.HandleFunc("POST /api/skills/list", capri.GrokSkills, s.handleSkillsList)
	mux.HandleFunc("POST /api/skills/toggle", capri.GrokSkillsManage, s.handleSkillsToggle)
	mux.HandleFunc("POST /api/skills/add", capri.GrokSkillsManage, s.handleSkillsAdd)
	mux.HandleFunc("POST /api/skills/remove", capri.GrokSkillsManage, s.handleSkillsRemove)
	mux.HandleFunc("POST /api/skills/refresh-baseline", capri.GrokSkillsManage, s.handleSkillsRefreshBaseline)
	mux.HandleFunc("POST /api/hooks/list", capri.GrokHooks, s.handleHooksList)
	mux.HandleFunc("POST /api/hooks/action", capri.GrokHooksManage, s.handleHooksAction)
	mux.HandleFunc("POST /api/workflows/list", capri.GrokWorkflows, s.handleWorkflowsList)
	mux.HandleFunc("POST /api/commands-list", capri.Commands, s.handleCommandsList)
	mux.HandleFunc("POST /api/skills/reset", capri.GrokSkillsManage, s.handleSkillsReset)
	mux.HandleFunc("POST /api/skills/config", capri.GrokSkills, s.handleSkillsConfig)
}
