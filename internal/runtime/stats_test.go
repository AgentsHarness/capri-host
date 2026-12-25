package runtime

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestCodexGenerationRates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		driver := &testDriver{kind: "codex"}
		m := newTestManager(dir, driver)
		defer m.Shutdown()
		id := createForTest(t, m, driver.kind, dir)
		sendForTest(t, m, id, "first")
		events, unsubscribe := m.Subscribe()
		defer unsubscribe()
		emit := driver.get(id).emit
		usage := func(output int64) {
			emit(protocol.Event{Type: protocol.Usage, Usage: &protocol.UsageDelta{Tokens: capri.Tokens{OutputTokens: output, TotalTokens: output}}})
		}
		emit(protocol.Event{Type: protocol.Thought, Text: "first"})
		time.Sleep(500 * time.Millisecond)
		emit(protocol.Event{Type: protocol.Text, Text: "测试"})
		usage(30)
		emit(protocol.Event{Type: protocol.ToolCall, Tool: &protocol.Tool{ID: "a"}})
		time.Sleep(time.Second)
		emit(protocol.Event{Type: protocol.ToolCall, Tool: &protocol.Tool{ID: "b"}})
		time.Sleep(time.Second)
		emit(protocol.Event{Type: protocol.ToolUpdate, Tool: &protocol.Tool{ID: "b", Status: "completed"}})
		emit(protocol.Event{Type: protocol.ToolUpdate, Tool: &protocol.Tool{ID: "a", Status: "completed"}})
		emit(protocol.Event{Type: protocol.Text, Text: "next"})
		time.Sleep(500 * time.Millisecond)
		emit(protocol.Event{Type: protocol.Text, Text: "ok!"})
		usage(10)
		emit(protocol.Event{Type: protocol.Done})
		var rates []any
		for event := range events {
			if event["type"] == "done" {
				break
			}
			if event["type"] == "gen_rate" {
				if event["sessionId"] != id || event["active"] != (event["rate"] != nil) {
					t.Fatal(event)
				}
				rates = append(rates, event["rate"])
			}
		}
		if len(rates) != 4 || rates[0] != 4.0 || rates[1] != nil || rates[2] != 6.0 || rates[3] != nil {
			t.Fatalf("stream rates and resets: %v", rates)
		}
		// The second turn has usage, but no completed time window yet.
		sendForTest(t, m, id, "second")
		usage(100)
		stats, err := m.SessionStats(t.Context(), dir, id)
		if err != nil || stats.OutputTokens != 140 || stats.TokensPerSec != 40 || stats.ToolDurationMs != 3000 {
			t.Fatal(stats, err)
		}
	})
}

func TestRuntimeStreamStartAndToolDeltaGenRates(t *testing.T) {
	dir := t.TempDir()
	driver := &testDriver{kind: "dsh"}
	m := newTestManager(dir, driver)
	defer m.Shutdown()
	id := createForTest(t, m, driver.kind, dir)
	sendForTest(t, m, id, "write file")
	events, unsubscribe := m.Subscribe()
	defer unsubscribe()
	emit := driver.get(id).emit

	// Single chunk arriving >=500ms after streamStartMs publishes immediately
	// with the first chunk included in the numerator (matching Grok).
	emit(protocol.Event{Type: protocol.Thought, Text: "1234567890", StreamStartMs: 1000, TimestampMs: 1500})
	// Tool-call argument delta continues updating gen_rate without emitting a scrollback chunk.
	emit(protocol.Event{Type: protocol.StreamDelta, Text: "abcdefghij", StreamStartMs: 1000, TimestampMs: 2000})
	emit(protocol.Event{Type: protocol.ToolCall, Tool: &protocol.Tool{ID: "call-1", Title: "write"}})
	emit(protocol.Event{Type: protocol.Done})

	var rates []any
	var chunks int
	for ev := range events {
		if ev["type"] == "done" {
			break
		}
		if ev["type"] == "chunk" {
			chunks++
		}
		if ev["type"] == "gen_rate" {
			rates = append(rates, ev["rate"])
		}
	}
	if chunks != 0 {
		t.Fatalf("StreamDelta leaked %d scrollback chunk(s)", chunks)
	}
	if len(rates) != 3 || rates[0] != 20.0 || rates[1] != 20.0 || rates[2] != nil {
		t.Fatalf("rates = %v, want [20 20 <nil>]", rates)
	}
}

func TestCapriMetricsWithoutNativeStats(t *testing.T) {
	dir := t.TempDir()
	driver := &testDriver{kind: "example"}
	m := newTestManager(dir, driver)
	id := createForTest(t, m, driver.kind, dir)
	other := createForTest(t, m, driver.kind, dir)
	_, _, err := m.PromptWithOpts(t.Context(), id, []capri.ContentBlock{{"type": "text", "text": "one"}, {"type": "image", "data": "abc"}}, capri.PromptOpts{})
	if err != nil {
		t.Fatal(err)
	}
	p := driver.get(id)
	p.emit(protocol.Event{Type: "tool_call", Tool: &protocol.Tool{ID: "a"}})
	for _, used := range []int64{100, 40} {
		p.emit(protocol.Event{Type: "usage", Context: &capri.ContextUsage{Used: &used, Size: 1000}, Model: "m", Usage: &protocol.UsageDelta{Tokens: capri.Tokens{InputTokens: used, TotalTokens: used, ModelCalls: 1}}})
	}
	p.emit(protocol.Event{Type: "done"})
	before, err := m.SessionStats(t.Context(), dir, id)
	if err != nil || before.UsageSeq == nil || *before.UsageSeq != 2 || before.TotalTokens != 140 {
		t.Fatal(before, err)
	}
	m.Shutdown()
	m = newTestManager(dir, driver)
	defer m.Shutdown()
	stats, err := m.SessionStats(t.Context(), dir, id)
	if err != nil || stats.UsageSeq == nil || *stats.UsageSeq != 0 || stats.Turns != 1 || stats.Steps != 1 || stats.ModelCalls != 2 || stats.TotalTokens != 140 || stats.Context == nil || *stats.Context.Used != 40 {
		t.Fatal(stats, err)
	}
	detail, err := m.SessionDetails(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	window := detail.(capri.Details).Context
	if *window.UsagePct != 4 || *window.FreeTokens != 960 {
		t.Fatal(window)
	}
	if _, err := m.SessionStats(t.Context(), dir+"/other", id); err == nil {
		t.Fatal("foreign working directory accepted")
	}
	if stats, err := m.SessionStats(t.Context(), dir, other); err != nil || stats.TotalTokens != 0 || stats.Context != nil {
		t.Fatal("cross-session metrics", stats, err)
	}
	if len(m.Snapshot().Roster) != 0 {
		t.Fatal("reading statistics opened an idle session")
	}
}

func TestMetricsOneTurnAndPartialCost(t *testing.T) {
	m := protocol.NewMetrics(100, 200)
	ticks := int64(0)
	call := protocol.UsageDelta{Tokens: capri.Tokens{InputTokens: 4, OutputTokens: 1, TotalTokens: 5, Turns: 9, ModelCalls: 1}, CostUSDTicks: &ticks}
	m.Add("free", call, 100, true)
	call.CostUSDTicks = nil
	m.Add("other", call, 150, false)
	m.Stats.Turns = 1
	m.SetTotals(m.Report.Total)
	u := m.Usage()
	free := u.ModelUsage["free"]
	if m.Report.Total.Turns != 1 || u.ModelCalls != 2 || u.TotalTokens != 10 || u.CostUSDTicks != nil || !u.CostIsPartial || free.CostUSDTicks == nil || *free.CostUSDTicks != 0 || u.ModelUsage["other"].CostUSDTicks != nil {
		t.Fatal(u)
	}
}

func TestHistoryMetricsPerCallGenRateAndTTFT(t *testing.T) {
	dir := t.TempDir()
	driver := &testDriver{kind: "opencode"}
	m := newTestManager(dir, driver)
	defer m.Shutdown()
	current := m.newSession(Record{ID: "oc_1", Runtime: "opencode", Cwd: dir, NativeID: "ses_1"})
	m.sessions[current.record.ID] = current
	var buf []byte
	for _, row := range []map[string]any{
		{
			"params": map[string]any{
				"update": map[string]any{"sessionUpdate": "user_message_chunk", "content": map[string]any{"type": "text", "text": "hi"}},
				"_meta":  map[string]any{"promptId": "p1", "agentTimestampMs": int64(1000)},
			},
		},
		{
			"params": map[string]any{
				"update": map[string]any{
					"sessionUpdate": "usage_update",
					"modelId":       "m1",
					"usage": protocol.UsageDelta{
						Tokens:        capri.Tokens{InputTokens: 100, OutputTokens: 300, TotalTokens: 400, ModelCalls: 1},
						APIDurationMs: 6500,
						GenDurationMs: 1500,
						FirstTokenMs:  5000,
					},
				},
				"_meta": map[string]any{"promptId": "p1", "agentTimestampMs": int64(7500)},
			},
		},
		{
			"params": map[string]any{
				"update": map[string]any{
					"sessionUpdate": "usage_update",
					"modelId":       "m1",
					"usage": protocol.UsageDelta{
						Tokens:        capri.Tokens{InputTokens: 200, OutputTokens: 150, TotalTokens: 350, ModelCalls: 1},
						APIDurationMs: 3500,
						GenDurationMs: 1500,
						FirstTokenMs:  2000,
					},
				},
				"_meta": map[string]any{"promptId": "p1", "agentTimestampMs": int64(11000)},
			},
		},
		{
			"params": map[string]any{
				"update": map[string]any{"sessionUpdate": "turn_completed", "stop_reason": "end_turn", "elapsed_ms": int64(10000)},
				"_meta":  map[string]any{"promptId": "p1", "agentTimestampMs": int64(11000)},
			},
		},
	} {
		line, _ := json.Marshal(row)
		buf = append(buf, line...)
		buf = append(buf, '\n')
	}
	if err := os.MkdirAll(filepath.Dir(current.path(".jsonl")), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(current.path(".jsonl"), buf, 0600); err != nil {
		t.Fatal(err)
	}
	stats, err := current.historyMetrics(t.Context(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Stats.LLMDurationMs != 10000 || stats.Stats.FirstTokenAvgMs != 3500 || stats.Stats.TokensPerSec != 150 {
		t.Fatalf("unexpected stats: llm=%d ttft=%d tps=%v", stats.Stats.LLMDurationMs, stats.Stats.FirstTokenAvgMs, stats.Stats.TokensPerSec)
	}
}
