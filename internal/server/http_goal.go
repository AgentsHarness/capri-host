package server

import (
	"net/http"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// ── /api/goal/* — host-side goal engine control (TUI /goal parity) ──
// The ACP wire has no goal control methods; these endpoints drive the
// host's GoalEngine directly (see internal/acp/goal.go). Each returns
// {ok:true, goal:<state|null>} where state mirrors the TUI's
// goal_updated payload so the frontend renders it unchanged.

// handleGoalSet — POST /api/goal/set {objective, tokenBudget?, sessionId?}
// → start (or restart) an autonomous goal bound to the given session
// (empty sessionId resolves to the active one). The first turn is fired
// automatically by the host with the goal instruction injected.
func (s *Server) handleGoalSet(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Objective   string `json:"objective"`
		TokenBudget int64  `json:"tokenBudget"`
		SessionID   string `json:"sessionId,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	state, err := s.grok.GoalSet(r.Context(), body.SessionID, body.Objective, body.TokenBudget)
	if err != nil {
		writeAgentError(w, "goal/set", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "goal": state})
}

// handleGoalStatus — POST /api/goal/status {sessionId?} → current goal
// state of the given session (no agent round-trip; instant). goal is null
// when that session has no goal; goals on other sessions are independent.
func (s *Server) handleGoalStatus(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID string `json:"sessionId,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	state, err := s.grok.GoalStatus(body.SessionID)
	if err != nil {
		writeAgentError(w, "goal/status", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "goal": state})
}

// handleGoalPause — POST /api/goal/pause {sessionId?} → pause an active
// goal on the given session.
func (s *Server) handleGoalPause(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID string `json:"sessionId,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	state, err := s.grok.GoalPause(body.SessionID)
	if err != nil {
		writeAgentError(w, "goal/pause", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "goal": state})
}

// handleGoalResume — POST /api/goal/resume {sessionId?} → resume a paused
// goal on the given session.
func (s *Server) handleGoalResume(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID string `json:"sessionId,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	state, err := s.grok.GoalResume(body.SessionID)
	if err != nil {
		writeAgentError(w, "goal/resume", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "goal": state})
}

// handleGoalClear — POST /api/goal/clear {sessionId?} → clear the goal on
// the given session.
func (s *Server) handleGoalClear(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID string `json:"sessionId,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	state, err := s.grok.GoalClear(body.SessionID)
	if err != nil {
		writeAgentError(w, "goal/clear", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "goal": state})
}

// registerGoalRoutes 注册本域路由（路由与实现同址）。
func (s *Server) registerGoalRoutes(mux extensionRoutes) {
	// ── goal engine (TUI /goal parity; host-side, see http_goal.go) ──
	mux.HandleFunc("POST /api/goal/set", capri.HostGoalManage, s.handleGoalSet)
	mux.HandleFunc("POST /api/goal/status", capri.HostGoal, s.handleGoalStatus)
	mux.HandleFunc("POST /api/goal/pause", capri.HostGoalManage, s.handleGoalPause)
	mux.HandleFunc("POST /api/goal/resume", capri.HostGoalManage, s.handleGoalResume)
	mux.HandleFunc("POST /api/goal/clear", capri.HostGoalManage, s.handleGoalClear)
}
