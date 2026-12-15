package server

import (
	"net/http"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Goal engines belong to the session owner. Only the pre-v10 aliases may
// default to the active session of a legacy single-provider client.
func (s *Server) goals(target capri.Target, runtimeID string, manage, idle bool) (protocol.Goals, error) {
	if catalog, ok := s.bridge.(interface {
		GoalController(capri.Target, string, bool, bool) (protocol.Goals, error)
	}); ok {
		return catalog.GoalController(target, runtimeID, manage, idle)
	}
	if engine, ok := s.bridge.(protocol.Goals); ok {
		return engine, nil
	}
	return nil, protocol.ErrUnsupported
}

func (s *Server) registerGoalRoutes(mux *http.ServeMux) {
	for _, action := range []string{"set", "status", "pause", "resume", "clear"} {
		legacy := "/api/goal/" + action
		mux.HandleFunc("POST "+legacy, func(w http.ResponseWriter, r *http.Request) {
			s.handleGoal(w, r, action, true)
		})
		mux.HandleFunc("POST "+extensionPaths[legacy], func(w http.ResponseWriter, r *http.Request) {
			s.handleGoal(w, r, action, false)
		})
	}
}

func (s *Server) handleGoal(w http.ResponseWriter, r *http.Request, action string, legacy bool) {
	var body struct {
		extensionTarget
		Objective   string `json:"objective"`
		TokenBudget int64  `json:"tokenBudget"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if err := body.normalize(); err != nil {
		writeProtocolError(w, err)
		return
	}
	if body.ID == "" {
		if !legacy {
			writeProtocolError(w, protocol.ErrInvalid)
			return
		}
		if s.grok != nil {
			body.ID = s.grok.ActiveSessionID()
		}
	}
	target := capri.Target{SessionID: body.ID, Cwd: body.Cwd}
	engine, err := s.goals(target, body.Runtime, action != "status", action == "set" || action == "resume")
	if err != nil {
		writeAgentError(w, "goal/"+action, err)
		return
	}
	var state map[string]any
	switch action {
	case "set":
		state, err = engine.GoalSet(r.Context(), body.ID, body.Objective, body.TokenBudget)
	case "status":
		state, err = engine.GoalStatus(body.ID)
	case "pause":
		state, err = engine.GoalPause(body.ID)
	case "resume":
		state, err = engine.GoalResume(body.ID)
	case "clear":
		state, err = engine.GoalClear(body.ID)
	}
	if err != nil {
		writeAgentError(w, "goal/"+action, err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "goal": state})
}
