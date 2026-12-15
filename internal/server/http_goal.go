package server

import (
	"net/http"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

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
	for path, action := range map[string]string{
		capri.HostGoalSetPath: "set", capri.HostGoalStatusPath: "status", capri.HostGoalPausePath: "pause",
		capri.HostGoalResumePath: "resume", capri.HostGoalClearPath: "clear",
	} {
		mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
			s.handleGoal(w, r, action)
		})
	}
}

func (s *Server) handleGoal(w http.ResponseWriter, r *http.Request, action string) {
	var body struct {
		extensionTarget
		Objective   string `json:"objective"`
		TokenBudget int64  `json:"tokenBudget"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.ID == "" || body.normalize() != nil {
		writeProtocolError(w, protocol.ErrInvalid)
		return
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
