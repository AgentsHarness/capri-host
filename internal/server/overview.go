package server

import (
	"cmp"
	"net/http"
	"time"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type overviewRow struct {
	SessionID string `json:"sessionId"`
	RuntimeID string `json:"runtimeId"`
	Agent     string `json:"agent"`
	Cwd       string `json:"cwd"`
	Title     string `json:"title"`
	State     string `json:"state"`
	At        int64  `json:"at"`
	Pending   int    `json:"pending,omitempty"`
	Action    string `json:"action,omitempty"`
}

func sessionOverview(snapshot capri.Status, since int64) []overviewRow {
	agents := make(map[string]string)
	for _, runtime := range snapshot.Runtimes {
		agents[runtime.ID] = runtime.Name
	}
	waiting := make(map[string][]capri.PendingReq)
	for _, request := range snapshot.PendingRequests {
		waiting[request.SessionID] = append(waiting[request.SessionID], request)
	}
	rows := make([]overviewRow, 0)
	for _, session := range snapshot.Roster {
		runtime := cmp.Or(session.RuntimeID, snapshot.DefaultRuntimeID)
		row := overviewRow{
			SessionID: session.SessionID, RuntimeID: runtime, Agent: cmp.Or(agents[runtime], runtime),
			Cwd: session.Cwd, Title: session.Title, At: max(session.LastActiveAt, session.CreatedAt),
		}
		requests := waiting[session.SessionID]
		switch {
		case len(requests) > 0 || session.AwaitingInput:
			row.Pending = max(1, len(requests))
			row.State = "question"
			for _, request := range requests {
				if request.InteractionKind == "permission" || request.PermissionMeta {
					row.State = "approval"
				}
				row.At = max(row.At, request.ReceivedAt)
			}
		case session.Compacting:
			row.State = "compacting"
		case session.Busy:
			row.State = "running"
			row.Action = session.LastAction
		case session.LastTurnAt >= since && session.LastTurnAt > 0:
			row.At = session.LastTurnAt
			row.State = "finished"
			if session.LastTurnFailed {
				row.State = "failed"
			}
		default:
			continue
		}
		rows = append(rows, row)
	}
	return rows
}

func (s *Server) handleOverview(w http.ResponseWriter, _ *http.Request) {
	snapshot := s.bridge.Snapshot()
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{
		"hostId": snapshot.HostID,
		"rows":   sessionOverview(snapshot, time.Now().Add(-24*time.Hour).UnixMilli()),
	})
}
