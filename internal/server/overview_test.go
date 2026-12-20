package server

import (
	"encoding/json"
	"strings"
	"testing"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestSessionOverview(t *testing.T) {
	var snapshot capri.Status
	snapshot.DefaultRuntimeID = "grok"
	snapshot.PendingRequests = []capri.PendingReq{
		{SessionID: "wait", ReceivedAt: 157, InteractionKind: "permission", Params: map[string]any{"command": "private"}},
		{SessionID: "wait", ReceivedAt: 149, InteractionKind: "question"},
		{SessionID: "ask", ReceivedAt: 153, InteractionKind: "question"},
	}
	for _, session := range []capri.SessionState{
		{SessionID: "wait", Busy: true, LastActiveAt: 150},
		{SessionID: "ask", Busy: true, RuntimeID: "codex"},
		{SessionID: "active", Busy: true, LastTurnFailed: true, LastTurnAt: 126},
		{SessionID: "fresh", LastTurnAt: 100},
		{SessionID: "old", LastTurnAt: 99},
		{SessionID: "broken", LastTurnAt: 120, LastTurnFailed: true},
		{SessionID: "empty", LastActiveAt: 199},
	} {
		snapshot.Roster = append(snapshot.Roster, session.Snapshot())
	}
	rows := sessionOverview(snapshot, 100)
	if len(rows) != 5 || rows[0].State != "approval" || rows[0].Pending != 2 || rows[0].At != 157 ||
		rows[0].RuntimeID != "grok" || rows[1].State != "question" || rows[1].RuntimeID != "codex" ||
		rows[2].State != "running" || rows[3].State != "finished" || rows[4].State != "failed" {
		t.Fatalf("unexpected overview: %+v", rows)
	}
	data, err := json.Marshal(rows)
	if err != nil || strings.Contains(string(data), "private") {
		t.Fatalf("overview exposed request params: %s", data)
	}
}
