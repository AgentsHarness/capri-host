package hub

import (
	"testing"

	"github.com/AgentsHarness/capri-hub/wire"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestAudienceFollowsChildSessionOnly(t *testing.T) {
	client := new(Client)
	client.setAudience(wire.Audience{Sessions: []string{"parent"}})
	for _, update := range []map[string]any{
		{"subagentId": "operation", "childSessionId": "child", "parentSessionId": "parent"},
		{"subagent_id": "native-op", "child_session_id": "native-child", "parent_session_id": "parent"},
		{"subagentId": "other", "childSessionId": "foreign", "parentSessionId": "other"},
		{"childSessionId": "conflicting", "child_session_id": "different"},
	} {
		client.trimUnwatched([]capri.Event{{"type": "subagent_spawned", "sessionId": "parent", "update": update}})
	}
	for _, id := range []string{"child", "native-child", "operation", "native-op", "foreign", "conflicting", "different"} {
		event := capri.Event{"type": "chunk", "sessionId": id, "text": "content", "seq": 42}
		client.trimUnwatched([]capri.Event{event})
		keep := id == "child" || id == "native-child"
		if (event["text"] == "content") != keep || event["seq"] != 42 || !keep && event["type"] != "trimmed" {
			t.Fatal(id, event)
		}
	}
}
