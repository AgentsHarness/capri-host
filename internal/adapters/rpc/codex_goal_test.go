package rpc

import (
	"errors"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestCodexGoal(t *testing.T) {
	for _, line := range []string{"/goal", "/goal status", "/goal\n任务", "/goal\tresume"} {
		if !isCodexGoal(line) {
			t.Fatalf("did not recognize %q", line)
		}
	}
	for _, line := range []string{"/goals", "/goal.md", " /goal resume", "\\/goal clear", "text /goal pause"} {
		if isCodexGoal(line) {
			t.Fatalf("treated literal text as a command %q", line)
		}
	}
	p := &peer{}
	prompt := protocol.Prompt{Blocks: []capri.ContentBlock{{"type": "text", "text": "/goal inspect"}, {"type": "image"}}}
	if err := p.startCodex(t.Context(), prompt); !errors.Is(err, protocol.ErrInvalid) {
		t.Fatal("accepted a goal with attachments", err)
	}
	for _, invalid := range []object{
		{}, {"goal": object{"threadId": "other", "status": "active", "objective": "unrelated"}},
		{"goal": object{"threadId": "current", "objective": "missing status"}},
		{"goal": object{"threadId": "current", "status": "active", "objective": " "}},
	} {
		if _, err := decodeCodexGoal(invalid, "current"); !errors.Is(err, protocol.ErrConflict) {
			t.Fatal("accepted malformed or foreign goal", invalid)
		}
	}
	if goal, err := decodeCodexGoal(object{"goal": nil}, "current"); err != nil || goal != nil {
		t.Fatal(goal, err)
	}
}
