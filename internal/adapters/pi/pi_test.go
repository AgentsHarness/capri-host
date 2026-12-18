package pi

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func TestModelCatalogUsesEachModelsThinkingLevels(t *testing.T) {
	current := object{"provider": "p", "id": "active", "reasoning": true}
	catalog := modelCatalog(object{"model": current, "thinkingLevel": "high"}, object{"models": []any{
		current,
		object{"provider": "p", "id": "other/flash", "reasoning": true, "thinkingLevelMap": object{
			"off": "none", "minimal": nil, "medium": nil, "xhigh": nil, "max": "maximum",
		}},
		object{"provider": "p", "id": "gpt", "reasoning": true, "thinkingLevelMap": object{
			"off": nil, "minimal": nil, "xhigh": "xhigh", "max": "max",
		}},
		object{"provider": "p", "id": "default", "reasoning": true},
		object{"provider": "p", "id": "plain", "reasoning": false},
	}}, object{"levels": []any{"low", "high"}})
	want := map[string][]string{
		"p/active":      {"low", "high"},
		"p/other/flash": {"off", "low", "high", "max"},
		"p/gpt":         {"low", "medium", "high", "xhigh", "max"},
		"p/default":     {"off", "minimal", "low", "medium", "high"},
		"p/plain":       nil,
	}
	if catalog.CurrentModelID != "p/active" || catalog.ReasoningEffort != "high" || len(catalog.AvailableModels) != len(want) {
		t.Fatal(catalog)
	}
	for _, model := range catalog.AvailableModels {
		levels, ok := want[model.ModelID]
		if !ok || !slices.Equal(model.ReasoningEfforts, levels) {
			t.Errorf("%s levels = %v, want %v", model.ModelID, model.ReasoningEfforts, levels)
		}
		delete(want, model.ModelID)
	}
}

func TestNativeBranchHistory(test *testing.T) {
	dir := test.TempDir()
	path := filepath.Join(dir, "native.jsonl")
	file, err := os.Create(path)
	if err != nil {
		test.Fatal(err)
	}
	encoder := json.NewEncoder(file)
	for _, row := range []object{
		{"type": "session", "id": "native", "cwd": dir},
		{"type": "message", "id": "root", "message": object{"role": "user", "content": "original"}},
		{"type": "message", "id": "discard", "parentId": "root", "message": object{"role": "assistant", "content": "discarded answer"}},
		{"type": "compaction", "id": "summary", "parentId": "root"},
		{"type": "message", "id": "branch", "parentId": "summary", "message": object{"role": "assistant", "content": []object{{"type": "text", "text": "kept answer"}}}},
	} {
		if err := encoder.Encode(row); err != nil {
			test.Fatal(err)
		}
	}
	if err := file.Close(); err != nil {
		test.Fatal(err)
	}
	driver := Driver{SessionsDir: dir}
	records := driver.Discover()
	if len(records) != 1 || records[0].Title != "original" {
		test.Fatal(records)
	}
	rows, err := driver.History(test.Context(), records[0].HistorySource)
	raw, _ := json.Marshal(rows)
	if err != nil || len(rows) != 4 || strings.Contains(string(raw), "discarded") || !strings.Contains(string(raw), "kept answer") || !strings.Contains(string(raw), "auto_compact_completed") {
		test.Fatal(string(raw), err)
	}
	records[0].NativeID = "other"
	if _, err := driver.History(test.Context(), records[0].HistorySource); err == nil {
		test.Fatal("replaced history accepted")
	}
}

func TestThinkingBlocksLiveAndNativeHistory(t *testing.T) {
	var events []protocol.Event
	p := peer{sink: protocol.Sink{Emit: func(event protocol.Event) { events = append(events, event) }}}
	update := func(delta object) {
		p.receive(nil, object{"type": "message_update", "assistantMessageEvent": delta})
	}
	update(object{"type": "thinking_delta", "delta": "first", "capriThought": object{"id": "a", "startMs": 5100.0}})
	update(object{"type": "thinking_end", "content": "first", "capriThought": object{"id": "a", "startMs": 5100.0, "endMs": 5400.0, "streamed": true}})
	update(object{"type": "thinking_end", "content": "second", "capriThought": object{"id": "b", "endMs": 8000.0}})
	if len(events) != 3 || events[0].Text != "first" || events[0].Thought.ID != "a" || events[1].Text != "" ||
		events[1].Thought != (protocol.ThoughtSpan{ID: "a", StartMs: 5100, EndMs: 5400}) || events[2].Text != "second" || events[2].Thought.EndMs != 0 {
		t.Fatal(events)
	}
	dir := t.TempDir()
	file := filepath.Join(dir, "pi.jsonl")
	header, _ := json.Marshal(object{"type": "session", "id": "native", "cwd": dir})
	data := string(header) + `
{"type":"message","id":"u","message":{"role":"user","timestamp":1,"content":"prompt"}}
{"type":"message","id":"msg","parentId":"u","message":{"role":"assistant","timestamp":5000,"content":[{"type":"thinking","thinking":"first"},{"type":"thinking","thinking":"second"}],"capriThoughtSpans":{"0":{"id":"a","startMs":5100,"endMs":5400}}}}
`
	if err := os.WriteFile(file, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	rows, err := (Driver{}).History(t.Context(), protocol.HistorySource{File: file, Cwd: dir, NativeID: "native"})
	if err != nil || len(rows) != 4 {
		t.Fatal(rows, err)
	}
	first := rows[1]["params"].(object)["_meta"].(object)
	second := rows[2]["params"].(object)["_meta"].(object)
	if first["thoughtId"] != "a" || first["thoughtStartMs"] != int64(5100) || first["thoughtEndMs"] != int64(5400) ||
		second["thoughtId"] != "msg:thinking:1" || second["thoughtStartMs"] != nil || second["thoughtEndMs"] != nil {
		t.Fatal(first, second)
	}
}

func TestRetryStatus(t *testing.T) {
	var events []protocol.Event
	p := &peer{sink: protocol.Sink{Emit: func(event protocol.Event) { events = append(events, event) }}}
	p.receive(nil, object{"type": "auto_retry_start"})
	if !p.retrying.Load() || len(events) != 1 || events[0].Type != protocol.RetryStatus || !events[0].Retrying {
		t.Fatal(events)
	}
	p.receive(nil, object{"type": "auto_retry_end"})
	if p.retrying.Load() || len(events) != 2 || events[1].Type != protocol.RetryStatus || events[1].Retrying {
		t.Fatal(events)
	}
}

func TestSettledAfterRetryAndToolUpdates(test *testing.T) {
	var events []protocol.Event
	connection := &peer{sink: protocol.Sink{Emit: func(event protocol.Event) { events = append(events, event) }}}
	feed := func(frame object) { connection.receive(nil, frame) }
	feed(object{"type": "message_end", "message": object{"role": "assistant", "stopReason": "error", "errorMessage": "retry"}})
	feed(object{"type": "agent_end", "willRetry": true})
	if len(events) != 0 {
		test.Fatal("premature terminal", events)
	}
	feed(object{"type": "tool_execution_start", "toolName": "read", "toolCallId": "req"})
	feed(object{"type": "tool_execution_end", "toolName": "read", "toolCallId": "req", "isError": true})
	feed(object{"type": "message_update", "assistantMessageEvent": object{"type": "text_delta", "delta": "answer"}})
	feed(object{"type": "message_end", "message": object{"role": "assistant", "stopReason": "stop"}})
	feed(object{"type": "agent_settled"})
	if len(events) != 4 || events[0].Tool.ID != "req" || events[1].Tool.Status != "failed" || events[2].Text != "answer" || events[3].Type != "done" {
		test.Fatal(events)
	}
	feed(object{"type": "agent_settled", "aborted": true})
	if events[4].Type != "cancelled" {
		test.Fatal(events[4])
	}
}

func TestUsageDuringToolsAndCompaction(t *testing.T) {
	var events []protocol.Event
	p := peer{sink: protocol.Sink{Emit: func(e protocol.Event) { events = append(events, e) }}}
	p.receive(nil, object{"type": "message_end", "message": object{
		"role": "assistant", "stopReason": "toolUse", "usage": object{"input": 10.0, "output": 3.0, "cacheRead": 40.0, "cacheWrite": 2.0, "totalTokens": 56.0},
	}})
	p.receive(nil, object{"type": "auto_compaction_end", "result": object{"summary": "ok"}})
	if len(events) != 2 || *events[0].Context.Used != 56 || events[0].Usage.TotalTokens != 55 || events[1].Context.Used != nil {
		t.Fatal(events)
	}
	m := protocol.NewMetrics(0, 0)
	m.Stats.Context = events[0].Context
	m.Stats.TotalTokens = 55
	raw := object{"userMessages": 2.0, "assistantMessages": 4.0, "toolCalls": 1.0, "tokens": object{"input": 70.0, "output": 22.0, "cacheRead": 20.0, "cacheWrite": 10.0},
		"contextUsage": object{"tokens": nil, "contextWindow": 128000.0}}
	applySessionStats(&m, raw)
	applySessionStats(&m, raw)
	if m.Stats.Context.Used != nil || m.Stats.Context.Size != 128000 || m.Stats.TotalTokens != 122 || m.Stats.CacheHitRate != 0.2 || m.Stats.ModelCalls != 4 || m.Stats.CostUSD != nil {
		t.Fatal(m.Stats)
	}
}
