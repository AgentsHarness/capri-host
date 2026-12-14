package runtime

import (
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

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
