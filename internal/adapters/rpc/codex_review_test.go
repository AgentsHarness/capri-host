package rpc

import (
	"errors"
	"maps"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestCodexReviewTargets(t *testing.T) {
	text := func(line string) protocol.Prompt {
		return protocol.Prompt{Blocks: []capri.ContentBlock{{"type": "text", "text": line}}}
	}
	for _, tc := range []struct {
		line string
		want object
	}{
		{"/review", object{"type": "uncommittedChanges"}},
		{"/review --uncommitted", object{"type": "uncommittedChanges"}},
		{"/review --base origin/main", object{"type": "baseBranch", "branch": "origin/main"}},
		{"/review --commit=81ad6dd", object{"type": "commit", "sha": "81ad6dd"}},
		{"/review  First line\nsecond line", object{"type": "custom", "instructions": "First line\nsecond line"}},
		{"/reviewer", nil},
		{" /review", nil},
		{"please /review", nil},
	} {
		got, err := codexReviewTarget(text(tc.line))
		if err != nil || !maps.Equal(got, tc.want) {
			t.Fatal(tc.line, got, err)
		}
	}
	p := &peer{}
	for _, line := range []string{"/review --commit", "/review --base", "/review --base=main next", "/review --commit --base", "/review --bad"} {
		handled, err := p.startCodexReview(t.Context(), text(line))
		if !handled || !errors.Is(err, protocol.ErrInvalid) {
			t.Fatal(line, handled, err)
		}
	}
}

func TestCodexReviewNestedTurnRouting(t *testing.T) {
	var events []protocol.Event
	p := &peer{turn: "root", codex: codexState{reviewStarting: true}, sink: protocol.Sink{Emit: func(e protocol.Event) { events = append(events, e) }}}
	p.codexEvent("error", object{"turnId": "root", "willRetry": true}, nil)
	p.codexEvent("turn/started", object{"turn": object{"id": "child", "rootTurnId": "root"}}, nil)
	p.codexEvent("turn/completed", object{"turn": object{"id": "unrelated", "status": "completed"}}, nil)
	if p.turn != "child" || len(events) != 0 {
		t.Fatal("lost interrupt target", p.turn, events)
	}
	for _, method := range []string{"item/started", "item/completed"} {
		p.codexEvent(method, object{"item": object{"type": "exitedReviewMode", "review": "Ready"}}, nil)
	}
	p.codexEvent("turn/completed", object{"turn": object{"id": "root", "status": "completed"}}, nil)
	if len(events) != 2 || events[0].Type != protocol.Text || events[0].Text != "Ready" || events[1].Type != protocol.Done || p.turn != "" || p.codex.reviewRoot != "" {
		t.Fatal("review terminal", events, p.turn, p.codex.reviewRoot)
	}
}
