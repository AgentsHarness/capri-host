package acp

import (
	"errors"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestKillActivityTaskChecksRegistryAndReceipt(t *testing.T) {
	owned := map[string]any{"task_id": "t1", "owner_session_id": "s1"}
	for _, tc := range []struct {
		name    string
		row     map[string]any
		receipt map[string]any // nil when the registry must prevent a kill request
		want    string
	}{
		{"native receipt", owned, map[string]any{"task_id": "t1", "outcome": "already_exited"}, "already_exited"},
		{"wrong task", owned, map[string]any{"taskId": "t2", "outcome": "killed"}, ""},
		{"wrong session", owned, map[string]any{"taskId": "t1", "sessionId": "s2", "outcome": "killed"}, ""},
		{"unknown outcome", owned, map[string]any{"taskId": "t1", "outcome": "pending"}, ""},
		{"foreign task", map[string]any{"task_id": "t1", "owner_session_id": "s2"}, nil, ""},
		{"foreground task", map[string]any{"task_id": "t1", "is_backgrounded": false}, nil, "not_found"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, w := readyBridge()
			done := make(chan struct{})
			var got capri.TaskKillResult
			var err error
			go func() {
				defer close(done)
				got, err = b.KillActivityTask(t.Context(), protocol.HistorySource{ID: "s1", Cwd: "/ws"}, "t1", "")
			}()
			resolveNext(t, b, w, map[string]any{"result": map[string]any{"tasks": []any{tc.row}}})
			if tc.receipt != nil {
				resolveNext(t, b, w, map[string]any{"result": tc.receipt})
			}
			<-done
			if tc.receipt == nil && w.last()["method"] != "_x.ai/task/list" {
				t.Fatal("kill reached the agent for an unowned task")
			}
			if tc.want == "" {
				if !errors.Is(err, protocol.ErrConflict) {
					t.Fatalf("expected conflict, got %+v, %v", got, err)
				}
			} else if err != nil || got.TaskID != "t1" || got.Outcome != tc.want {
				t.Fatalf("unexpected result %+v, %v", got, err)
			}
		})
	}
}
