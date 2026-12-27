package hub

import (
	"encoding/json"
	"reflect"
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
	if len(frame.Events) != 2 {
		t.Fatalf("missing trimmed placeholder: %s", frame.Events)
	}
	var hidden capri.Event
	want := capri.Event{"type": "trimmed", "seq": float64(2), "sessionId": "closed", "activity": "replying"}
	if err := json.Unmarshal(frame.Events[1], &hidden); err != nil || !reflect.DeepEqual(hidden, want) {
		t.Fatalf("unwatched event: %s, %v", frame.Events[1], err)
	}
	var event capri.Event
	if err := json.Unmarshal(frame.Events[0], &event); err != nil || event["text"] != "shown" || event["fullUpdate"] != nil {
		t.Fatalf("watched event: %s, %v", frame.Events[0], err)
	}
}

func TestUnwatchedActivityTransitions(t *testing.T) {
	c := &Client{out: newOutbox()}
	c.setAudience(wire.Audience{Watchers: 1, Sessions: []string{"open"}})
	for i, test := range []struct {
		event              capri.Event
		activity, id, tool string
	}{
		{capri.Event{"type": "thought", "text": "private", "thoughtId": "a"}, "thinking", "a", ""},
		{capri.Event{"type": "thought", "text": "", "thoughtId": "a"}, "thought_end", "a", ""},
		{capri.Event{"type": "tool_call", "toolCall": map[string]any{
			"toolCallId": "b", "title": "run private", "rawInput": map[string]any{"cmd": "private"},
		}}, "tool", "b", "tool"},
		{capri.Event{"type": "tool_call", "toolCall": map[string]any{
			"tool_call_id": "c", "title": "AwaitShell", "status": "pending",
		}}, "tool", "c", "waiting"},
		{capri.Event{"type": "tool_call_update", "toolCallUpdate": map[string]any{
			"toolCallId": "c", "status": "in_progress", "content": "private",
		}}, "tool", "c", ""},
		{capri.Event{"type": "tool_call_update", "toolCallUpdate": map[string]any{
			"toolCallId": "c", "status": "completed", "rawOutput": "private",
		}}, "tool_end", "c", ""},
		{capri.Event{"type": "user_message", "text": "private"}, "none", "", ""},
		{capri.Event{"type": "chunk", "text": "history", "msgSeq": 0}, "none", "", ""},
	} {
		seq := uint64(i + 1)
		test.event["sessionId"], test.event["seq"] = "closed", seq
		if err := c.logEvent(test.event); err != nil {
			t.Fatal(err)
		}
		frame, _ := c.out.frameAfter(seq - 1)
		want := capri.Event{"type": "trimmed", "seq": float64(seq), "sessionId": "closed", "activity": test.activity}
		if test.id != "" {
			want["activityId"] = test.id
		}
		if test.tool != "" {
			want["toolKind"] = test.tool
		}
		var got capri.Event
		if len(frame.Events) != 1 || json.Unmarshal(frame.Events[0], &got) != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("event %d: got %s, want %v", seq, frame.Events, want)
		}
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
