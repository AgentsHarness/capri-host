package protocol

import "testing"

func TestReplayBuilderNumericTypesAndMetadata(t *testing.T) {
	b := NewReplayBuilder("pub-1")
	b.SetPermission("default")
	b.BeginTurn("p-1", 1000)

	user := b.UserText(1000, "hello")
	params := user["params"].(map[string]any)
	meta := params["_meta"].(map[string]any)
	if _, ok := user["timestamp"].(float64); !ok {
		t.Fatalf("timestamp must be float64, got %T", user["timestamp"])
	}
	if _, ok := meta["agentTimestampMs"].(float64); !ok {
		t.Fatalf("agentTimestampMs must be float64, got %T", meta["agentTimestampMs"])
	}
	if meta["permission"] != "default" || meta["promptId"] != "p-1" {
		t.Fatalf("unexpected user meta: %+v", meta)
	}

	b.Thought(1500, "hmm", ThoughtSpan{ID: "t1", StartMs: 1200, EndMs: 1500})
	b.Tool(1600, ToolCall, Tool{ID: "c1", Kind: "execute", Status: "in_progress"})
	b.AssistantText(2000, "done")
	b.Usage(2100, "m1", &UsageDelta{APIDurationMs: 1000, GenDurationMs: 500, FirstTokenMs: 500})
	b.Compaction(2200, CompactCompleted, "auto")
	end := b.TurnCompleted(2500, "end_turn", 1500, "ok")

	endUpd := end["params"].(map[string]any)["update"].(map[string]any)
	if v, ok := endUpd["elapsed_ms"].(float64); !ok || v != 1500 {
		t.Fatalf("elapsed_ms must be float64(1500), got %T(%v)", endUpd["elapsed_ms"], endUpd["elapsed_ms"])
	}
	if len(b.Rows()) != 7 {
		t.Fatalf("expected 7 rows, got %d", len(b.Rows()))
	}
}
