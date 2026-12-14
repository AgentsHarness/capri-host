package pi

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func TestNativeUsageBoundaries(t *testing.T) {
	dir := t.TempDir()
	source := protocol.HistorySource{Cwd: dir, File: filepath.Join(dir, "events.jsonl"), NativeID: "n"}
	lines := fmt.Sprintf(`{"type":"session","id":"n","cwd":%q}
{"id":"u","type":"message","message":{"role":"user"}}
{"id":"a","parentId":"u","type":"message","message":{"role":"assistant","timestamp":100000,"model":"a","usage":{"input":5,"output":4,"cacheRead":3,"cacheWrite":2,"reasoning":1,"cost":{"total":0,"totalFromProvider":true}}}}
{"id":"b","parentId":"a","type":"message","message":{"role":"assistant","timestamp":200000,"model":"b","usage":{"input":2,"output":2,"cost":{"total":0.0123}}}}
{"id":"b","parentId":"a","type":"message","message":{"role":"assistant","timestamp":200000,"model":"b","usage":{"input":999}}}
{"id":"c","type":"compaction","parentId":"b"}
`, dir)
	if err := os.WriteFile(source.File, []byte(lines), 0600); err != nil {
		t.Fatal(err)
	}
	scan := func(from, to int64) protocol.Metrics {
		t.Helper()
		m, err := (Driver{}).Statistics(t.Context(), source, from, to)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	m := scan(0, 0)
	u := m.Usage()
	if u.TotalTokens != 18 || u.InputTokens != 12 || u.ReasoningTokens != 1 || u.CacheHitRate != .25 || u.CacheCreationTokens != 2 || u.Turns != 1 || u.ModelCalls != 2 || m.Report.Total.Turns != 1 || m.Stats.Context.Used != nil {
		t.Fatal(m.Stats, u)
	}
	a, b := u.ModelUsage["a"], u.ModelUsage["b"]
	if a.CostUSDTicks == nil || *a.CostUSDTicks != 0 || a.CostEstimated || !b.CostEstimated || !u.CostEstimated || u.CostUSDTicks == nil || *u.CostUSDTicks != 123000000 {
		t.Fatal(u)
	}
	if single := scan(200, 200); single.Report.Total.TotalTokens != 4 || single.Report.CoverageFrom != 200 || len(single.Report.ByModel) != 1 {
		t.Fatal(single.Report)
	}
	raw := object{"tokens": object{"input": 6., "output": 6., "cacheRead": 3., "cacheWrite": 3.}, "contextUsage": object{"tokens": 0., "contextWindow": 1000.}}
	for range 2 {
		applySessionStats(&m, raw)
	}
	if m.Stats.TotalTokens != 18 || m.Usage().ModelUsage != nil || m.Stats.CostUSD != nil || m.Stats.Context.Used == nil || *m.Stats.Context.Used != 0 {
		t.Fatal(m.Stats, m.Usage())
	}
	applySessionStats(&m, object{"tokens": object{"output": 1.}})
	if !m.Usage().UsageIsIncomplete || m.Stats.TotalTokens != 18 {
		t.Fatal(m.Usage())
	}
	if again := scan(0, 0); again.Usage().TotalTokens != 18 || again.Model != "b" || again.Stats.Context.Used != nil {
		t.Fatal(again)
	}
}

func TestLiveUsageMessageIdentity(t *testing.T) {
	var calls int
	p := peer{sink: protocol.Sink{Emit: func(e protocol.Event) {
		if e.Usage != nil {
			calls++
		}
	}}}
	for _, id := range []string{"a", "a", "b", "", ""} {
		p.receive(nil, object{"type": "message_end", "message": object{"role": "assistant", "id": id, "usage": object{"input": 5., "output": 1.}}})
	}
	if calls != 4 {
		t.Fatal(calls)
	}
}
