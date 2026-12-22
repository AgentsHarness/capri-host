package hub

import (
	"encoding/json"
	"testing"

	"github.com/AgentsHarness/capri-hub/wire"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestLogEventPreservesSharedPayload(t *testing.T) {
	c := &Client{out: newOutbox()}
	c.setAudience(wire.Audience{Sessions: []string{"open"}})
	open := capri.Event{"seq": uint64(1), "type": "chunk", "sessionId": "open", "text": "shown", "fullUpdate": "local"}
	closed := capri.Event{"seq": 2, "type": "chunk", "params": map[string]any{"sessionId": "closed"}, "text": "hidden"}
	for _, ev := range []capri.Event{open, closed} {
		if err := c.logEvent(ev); err != nil {
			t.Fatal(err)
		}
	}
	if open["fullUpdate"] != "local" || closed["type"] != "chunk" || closed["text"] != "hidden" {
		t.Fatal("modified a shared bus event")
	}
	frame, _ := c.out.frameAfter(0)
	if len(frame.Events) != 2 || string(frame.Events[1]) != string(wire.TrimmedEvent("closed", 2)) {
		t.Fatalf("missing trimmed placeholder: %s", frame.Events)
	}
	var event capri.Event
	if err := json.Unmarshal(frame.Events[0], &event); err != nil || event["text"] != "shown" || event["fullUpdate"] != nil {
		t.Fatalf("watched event: %s, %v", frame.Events[0], err)
	}
}

func TestAudienceFollowsChildSessionOnly(t *testing.T) {
	client := new(Client)
	client.setAudience(wire.Audience{Sessions: []string{"parent"}})
	for _, update := range []map[string]any{
		{"subagentId": "operation", "childSessionId": "child", "parentSessionId": "parent"},
		{"subagent_id": "native-op", "child_session_id": "native-child", "parent_session_id": "parent"},
		{"subagentId": "other", "childSessionId": "foreign", "parentSessionId": "other"},
		{"childSessionId": "conflicting", "child_session_id": "different"},
	} {
		client.shouldTrim(capri.Event{"type": "subagent_spawned", "sessionId": "parent", "update": update})
	}
	for _, id := range []string{"child", "native-child", "operation", "native-op", "foreign", "conflicting", "different"} {
		event := capri.Event{"type": "chunk", "sessionId": id, "text": "content", "seq": 42}
		trim := client.shouldTrim(event)
		keep := id == "child" || id == "native-child"
		if trim == keep {
			t.Fatal(id, event)
		}
	}
}
