package acp

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

// ledgerBridge 构造一个开启台账、指向临时 grok home 的 Bridge。
func ledgerBridge(t *testing.T, home string) *Bridge {
	t.Helper()
	return NewBridge(GrokConfig{
		Bin: "grok", HostID: "h", HostName: "host",
		GrokHome:        home,
		UsageLedgerOn:   true,
		UsageLedgerFile: filepath.Join(home, ".capri-host", usageLedgerFileName),
	})
}

// ledgerLine 生成一条带 prompt_id 的回合终态事件。
func ledgerLine(ts int64, promptID string, in, out, cached int64) string {
	return envLine(ts, map[string]any{
		"sessionUpdate": "turn_completed",
		"prompt_id":     promptID,
		"usage": map[string]any{
			"inputTokens":      in,
			"outputTokens":     out,
			"totalTokens":      in + out,
			"cachedReadTokens": cached,
			"modelCalls":       1,
			"modelUsage": map[string]any{
				"m1": map[string]any{
					"inputTokens": in, "outputTokens": out, "totalTokens": in + out,
					"cachedReadTokens": cached, "modelCalls": 1,
				},
			},
		},
	})
}

// 台账落盘后，即使源 updates.jsonl 被删（模拟 agent 的会话清理），
// 用量仍可查——这是本次改动的核心目的。
func TestUsageLedgerSurvivesSourceDeletion(t *testing.T) {
	home := t.TempDir()
	writeSessionFile(t, home, "/ws", "s1", []string{
		ledgerLine(100, "p1", 1000, 100, 800),
		ledgerLine(200, "p2", 2000, 200, 1500),
	})
	b := ledgerBridge(t, home)
	if err := b.syncUsageLedger(); err != nil {
		t.Fatal(err)
	}

	// 源文件存在时：盘上直扫 + 台账去重后，必须正好是一份（2 回合）。
	rep, err := b.UsageReport(t.Context(), "/ws", "", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Total.Turns != 2 || rep.Total.InputTokens != 3000 {
		t.Fatalf("源文件存在时 turns=%d input=%d，want 2/3000（不得双算）",
			rep.Total.Turns, rep.Total.InputTokens)
	}

	// 模拟会话清理：删掉源文件（真实清理会删除整个会话目录）。
	if err := os.Remove(filepath.Join(home, "sessions", EncodeCwdDirname("/ws"), "s1", "updates.jsonl")); err != nil {
		t.Fatal(err)
	}
	rep2, err := b.UsageReport(t.Context(), "/ws", "", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if rep2.Total.Turns != 2 || rep2.Total.InputTokens != 3000 || rep2.Total.OutputTokens != 300 {
		t.Fatalf("源文件删除后 turns=%d input=%d output=%d，want 2/3000/300（台账兜底）",
			rep2.Total.Turns, rep2.Total.InputTokens, rep2.Total.OutputTokens)
	}
	if rep2.Total.CachedReadTokens != 2300 {
		t.Fatalf("缓存命中读 = %d，want 2300", rep2.Total.CachedReadTokens)
	}
	m1 := rep2.ByModel["m1"]
	if m1.InputTokens != 3000 || m1.Turns != 2 {
		t.Fatalf("byModel.m1 = %+v，want input=3000 turns=2", m1)
	}
}

// 去重按 (sessionId, promptId) 幂等键：同一 prompt 被重复读到只记一次。
func TestUsageLedgerIdempotentRescan(t *testing.T) {
	home := t.TempDir()
	path := writeSessionFile(t, home, "/ws", "s1", []string{
		ledgerLine(100, "p1", 1000, 100, 0),
	})
	b := ledgerBridge(t, home)
	for i := 0; i < 3; i++ {
		if err := b.syncUsageLedger(); err != nil {
			t.Fatal(err)
		}
	}
	rep, err := b.UsageReport(t.Context(), "/ws", "", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Total.Turns != 1 || rep.Total.InputTokens != 1000 {
		t.Fatalf("重复同步后 turns=%d input=%d，want 1/1000", rep.Total.Turns, rep.Total.InputTokens)
	}

	// 追加一轮：mtime/size 变化后必须被增量收进来。
	writeSessionFile(t, home, "/ws", "s1", []string{
		ledgerLine(100, "p1", 1000, 100, 0),
		ledgerLine(200, "p2", 500, 50, 0),
	})
	if err := b.syncUsageLedger(); err != nil {
		t.Fatal(err)
	}
	rep2, err := b.UsageReport(t.Context(), "/ws", "", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if rep2.Total.Turns != 2 || rep2.Total.InputTokens != 1500 {
		t.Fatalf("追加后 turns=%d input=%d，want 2/1500", rep2.Total.Turns, rep2.Total.InputTokens)
	}
	_ = path
}

// 台账支持任意时间窗口，且窗口外不计入。
func TestUsageLedgerArbitraryWindow(t *testing.T) {
	home := t.TempDir()
	writeSessionFile(t, home, "/ws", "s1", []string{
		ledgerLine(1000, "p1", 100, 10, 0),
		ledgerLine(2000, "p2", 200, 20, 0),
		ledgerLine(3000, "p3", 400, 40, 0),
	})
	b := ledgerBridge(t, home)
	if err := b.syncUsageLedger(); err != nil {
		t.Fatal(err)
	}
	// 删源文件，强制只走台账。
	if err := os.Remove(filepath.Join(home, "sessions", EncodeCwdDirname("/ws"), "s1", "updates.jsonl")); err != nil {
		t.Fatal(err)
	}
	rep, err := b.UsageReport(t.Context(), "/ws", "", 1500, 3000)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Total.Turns != 2 || rep.Total.InputTokens != 600 {
		t.Fatalf("窗口 [1500,3000] turns=%d input=%d，want 2/600", rep.Total.Turns, rep.Total.InputTokens)
	}
	if rep.CoverageFrom != 2000 || rep.CoverageTo != 3000 {
		t.Fatalf("覆盖区间 = [%d,%d]，want [2000,3000]", rep.CoverageFrom, rep.CoverageTo)
	}
}

// 台账被手工删除后，游标必须一并失效，否则会跳过重扫留下永久缺口。
func TestUsageLedgerMetaInvalidatedWithEntries(t *testing.T) {
	home := t.TempDir()
	writeSessionFile(t, home, "/ws", "s1", []string{ledgerLine(100, "p1", 1000, 100, 0)})
	b := ledgerBridge(t, home)
	if err := b.syncUsageLedger(); err != nil {
		t.Fatal(err)
	}
	// 只删 entries、留下 meta（模拟用户清理或落盘中断）。
	if err := os.Remove(b.usageLedgerPath()); err != nil {
		t.Fatal(err)
	}
	fresh := ledgerBridge(t, home)
	if err := fresh.syncUsageLedger(); err != nil {
		t.Fatal(err)
	}
	rep, err := fresh.UsageReport(t.Context(), "/ws", "", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Total.Turns != 1 || rep.Total.InputTokens != 1000 {
		t.Fatalf("entries 丢失后 turns=%d input=%d，want 1/1000（游标须作废重扫）",
			rep.Total.Turns, rep.Total.InputTokens)
	}
}

// cwd 范围过滤：台账记录带 cwd，必须能按工作区隔离。
func TestUsageLedgerScopeByCwdAndSession(t *testing.T) {
	home := t.TempDir()
	writeSessionFile(t, home, "/ws1", "s1", []string{ledgerLine(100, "p1", 1000, 100, 0)})
	writeSessionFile(t, home, "/ws1", "s2", []string{ledgerLine(100, "p1", 2000, 200, 0)})
	writeSessionFile(t, home, "/ws2", "s3", []string{ledgerLine(100, "p1", 4000, 400, 0)})
	b := ledgerBridge(t, home)
	if err := b.syncUsageLedger(); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"/ws1", "/ws2"} {
		_ = os.Remove(filepath.Join(home, "sessions", EncodeCwdDirname(dir)))
	}
	// 删掉 s1/s3 的源文件，只留 s2：验证 session 级范围走台账。
	if err := os.Remove(filepath.Join(home, "sessions", EncodeCwdDirname("/ws1"), "s1", "updates.jsonl")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(home, "sessions", EncodeCwdDirname("/ws2"), "s3", "updates.jsonl")); err != nil {
		t.Fatal(err)
	}

	repWS1, err := b.UsageReport(t.Context(), "/ws1", "", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if repWS1.Total.InputTokens != 3000 {
		t.Fatalf("cwd=/ws1 input=%d，want 3000（s1 台账 + s2 盘上）", repWS1.Total.InputTokens)
	}

	repS2, err := b.UsageReport(t.Context(), "/ws1", "s2", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if repS2.Total.InputTokens != 2000 || repS2.Sessions != 1 {
		t.Fatalf("session=s2 input=%d sessions=%d，want 2000/1", repS2.Total.InputTokens, repS2.Sessions)
	}

	repAll, err := b.UsageReport(t.Context(), "", "", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if repAll.Total.InputTokens != 7000 {
		t.Fatalf("全范围 input=%d，want 7000", repAll.Total.InputTokens)
	}
}

// 台账关闭时行为与改动前一致（只扫盘上文件）。
func TestUsageLedgerDisabledFallsBackToScan(t *testing.T) {
	home := t.TempDir()
	writeSessionFile(t, home, "/ws", "s1", []string{ledgerLine(100, "p1", 1000, 100, 0)})
	b := NewBridge(GrokConfig{Bin: "grok", HostID: "h", HostName: "host", GrokHome: home})
	if err := b.syncUsageLedger(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(b.usageLedgerPath()); !os.IsNotExist(err) {
		t.Fatalf("台账关闭时不应写盘: %v", err)
	}
	rep, err := b.UsageReport(t.Context(), "/ws", "", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Total.Turns != 1 || rep.Total.InputTokens != 1000 {
		t.Fatalf("关闭台账 turns=%d input=%d，want 1/1000", rep.Total.Turns, rep.Total.InputTokens)
	}
}

// prompt_id 缺失的老数据用「文件内序号」派生键，重扫仍幂等。
func TestUsageLedgerKeyFallsBackWithoutPromptID(t *testing.T) {
	home := t.TempDir()
	line := envLine(100, map[string]any{
		"sessionUpdate": "turn_completed",
		"usage": map[string]any{
			"inputTokens": 700, "outputTokens": 70, "totalTokens": 770,
			"modelCalls": 1,
		},
	})
	writeSessionFile(t, home, "/ws", "s1", []string{line})
	b := ledgerBridge(t, home)
	for i := 0; i < 2; i++ {
		if err := b.syncUsageLedger(); err != nil {
			t.Fatal(err)
		}
	}
	rep, err := b.UsageReport(t.Context(), "/ws", "", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Total.Turns != 1 || rep.Total.InputTokens != 700 {
		t.Fatalf("无 prompt_id 重复同步 turns=%d input=%d，want 1/700", rep.Total.Turns, rep.Total.InputTokens)
	}
	// 无 modelUsage → 归 unknown。
	if _, ok := rep.ByModel[unknownModel]; !ok {
		t.Fatalf("无 modelUsage 应归 unknown，实际 byModel=%v", rep.ByModel)
	}
}

// 增量优化验证：未同步的新回合与新会话直接在查询时被感知，且未变动文件由台账直接提供。
func TestUsageReportPicksUpLiveChangesWithoutSync(t *testing.T) {
	home := t.TempDir()
	writeSessionFile(t, home, "/ws", "s1", []string{
		ledgerLine(100, "p1", 1000, 100, 800),
	})
	writeSessionFile(t, home, "/ws", "s2", []string{
		ledgerLine(150, "p2", 500, 50, 400),
	})
	b := ledgerBridge(t, home)
	if err := b.syncUsageLedger(); err != nil {
		t.Fatal(err)
	}

	rep1, err := b.UsageReport(t.Context(), "/ws", "", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if rep1.Total.Turns != 2 || rep1.Total.InputTokens != 1500 || rep1.Sessions != 2 {
		t.Fatalf("初始台账状态不符合预期: turns=%d input=%d sessions=%d",
			rep1.Total.Turns, rep1.Total.InputTokens, rep1.Sessions)
	}

	// 1) 追加新回合到 s1（不触发 syncUsageLedger）
	writeSessionFile(t, home, "/ws", "s1", []string{
		ledgerLine(100, "p1", 1000, 100, 800),
		ledgerLine(200, "p3", 2000, 200, 1600),
	})

	rep2, err := b.UsageReport(t.Context(), "/ws", "", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if rep2.Total.Turns != 3 || rep2.Total.InputTokens != 3500 || rep2.Sessions != 2 {
		t.Fatalf("追加回合后即时查询不正确: turns=%d input=%d sessions=%d, want 3/3500/2",
			rep2.Total.Turns, rep2.Total.InputTokens, rep2.Sessions)
	}

	// 2) 新增会话 s3（不触发 syncUsageLedger）
	writeSessionFile(t, home, "/ws", "s3", []string{
		ledgerLine(300, "p4", 800, 80, 600),
	})

	rep3, err := b.UsageReport(t.Context(), "/ws", "", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if rep3.Total.Turns != 4 || rep3.Total.InputTokens != 4300 || rep3.Sessions != 3 {
		t.Fatalf("新增会话后即时查询不正确: turns=%d input=%d sessions=%d, want 4/4300/3",
			rep3.Total.Turns, rep3.Total.InputTokens, rep3.Sessions)
	}
}

// 增量优化验证：多文件并发同步与僵尸游标清理 (GC)。
func TestUsageLedgerParallelSyncAndGC(t *testing.T) {
	home := t.TempDir()
	for i := 1; i <= 5; i++ {
		sid := "s" + strconv.Itoa(i)
		writeSessionFile(t, home, "/ws", sid, []string{
			ledgerLine(int64(100*i), "p"+sid, int64(1000*i), 100, 500),
		})
	}
	b := ledgerBridge(t, home)
	if err := b.syncUsageLedger(); err != nil {
		t.Fatal(err)
	}

	b.ledger.mu.Lock()
	if len(b.ledger.cursors) != 5 {
		t.Fatalf("初始同步后 cursors 数量=%d, want 5", len(b.ledger.cursors))
	}
	b.ledger.mu.Unlock()

	// 删除 s5 文件，模拟会话清理（真实清理会删除整个会话目录）
	s5Path := sessionUpdatesFile(home, "/ws", "s5")
	if err := os.Remove(s5Path); err != nil {
		t.Fatal(err)
	}

	// 再次触发同步，s5 的 cursor 应被 GC，但其 entry 保留在台账中
	if err := b.syncUsageLedger(); err != nil {
		t.Fatal(err)
	}

	b.ledger.mu.Lock()
	if _, exists := b.ledger.cursors[s5Path]; exists {
		t.Fatalf("已删除文件的 cursor 应当被清理，但依然存在: %s", s5Path)
	}
	if len(b.ledger.cursors) != 4 {
		t.Fatalf("GC 后 cursors 数量=%d, want 4", len(b.ledger.cursors))
	}
	b.ledger.mu.Unlock()

	// 查询时依然能查出全部 5 个会话的用量
	rep, err := b.UsageReport(t.Context(), "/ws", "", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Sessions != 5 || rep.Total.Turns != 5 {
		t.Fatalf("GC 游标后历史用量应当由台账完整保留: sessions=%d turns=%d, want 5/5",
			rep.Sessions, rep.Total.Turns)
	}
}

func TestUsageLedgerReplayAndMissingComponents(t *testing.T) {
	home := t.TempDir()
	line := `{"timestamp":100,"params":{"_meta":{"promptId":"p"},"update":{"sessionUpdate":"response_completed","usage":{"input_tokens":10,"output_tokens":5,"model_calls":2,"cached_read_tokens":3,"cache_creation_tokens":1,"reasoning_tokens":2,"model_usage":{"m":{"input_tokens":5,"output_tokens":2,"model_calls":1}}}}}}`
	path := writeSessionFile(t, home, "/ws", "s", []string{line, ledgerLine(101, "p", 100, 2, 0), ledgerLine(102, "", 1, 1, 0), ledgerLine(102, "", 1, 1, 0)})
	check := func(b *Bridge) {
		t.Helper()
		r, err := b.UsageReport(t.Context(), "/ws", "s", 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		diff := r.ByModel["unknown"]
		if r.Total.Turns != 3 || r.Total.TotalTokens != 19 || diff.TotalTokens != 8 || diff.OutputTokens != 3 || diff.CacheCreationTokens != 1 || diff.CachedReadTokens != 3 || diff.ReasoningTokens != 2 || diff.ModelCalls != 1 || diff.Turns != 0 {
			t.Fatal(r)
		}
		r, err = b.UsageReport(t.Context(), "/ws", "s", 101, 101)
		if err != nil || r.Total.Turns != 0 {
			t.Fatal(r, err)
		}
	}
	direct := NewBridge(GrokConfig{GrokHome: home})
	check(direct)
	if stats, err := direct.SessionStats(t.Context(), "/ws", "s"); err != nil || stats.TotalTokens != 19 || stats.CacheCreationTokens != 1 || stats.ReasoningTokens != 2 {
		t.Fatal(stats, err)
	}
	check(ledgerBridge(t, home))
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	check(ledgerBridge(t, home))
}

func TestLedgerMigratesAnonymousEntries(t *testing.T) {
	home := t.TempDir()
	b := ledgerBridge(t, home)
	if err := os.MkdirAll(filepath.Dir(b.usageLedgerPath()), 0700); err != nil {
		t.Fatal(err)
	}
	old := `{"ts":100,"sessionId":"s","cwd":"/ws","top":{"inputTokens":4,"outputTokens":1,"totalTokens":5}}
{"ts":200,"sessionId":"s","cwd":"/ws","top":{"inputTokens":7,"outputTokens":2,"totalTokens":9}}
`
	if err := os.WriteFile(b.usageLedgerPath(), []byte(old), 0600); err != nil {
		t.Fatal(err)
	}
	writeSessionFile(t, home, "/ws", "s", []string{
		`{"timestamp":100,"params":{"_meta":{"promptId":"one"},"update":{"sessionUpdate":"turn_completed","usage":{"inputTokens":4,"outputTokens":1,"totalTokens":5}}}}`,
		`{"timestamp":200,"params":{"update":{"sessionUpdate":"turn_completed","usage":{"inputTokens":7,"outputTokens":2,"totalTokens":9}}}}`,
	})
	for range 2 {
		r, err := ledgerBridge(t, home).UsageReport(t.Context(), "/ws", "s", 0, 0)
		if err != nil || r.Total.Turns != 2 || r.Total.TotalTokens != 14 {
			t.Fatal(r, err)
		}
	}
}
