package acp

import (
	"strings"
	"testing"
	"time"
)

// ── 生成输出速率（gen_rate 事件，字符/秒）────────────────────────────
// 两种口径：
//   - agent 路径（_meta.agentTimestampMs + streamStartMs）：速率 = 流起点
//     之后的全部字符（含首包） / 墙钟，累计自平滑、无 EMA；
//   - 回退路径（无 streamStartMs / host 时间）：首包只打钟，速率 = 首包
//     之后字符 / 累计 gap，轻 EMA(α=0.2)，显示硬顶 2000 c/s。
// 无 token 换算、无回合末冻结——只在输出过程中显示，输出结束广播
// active:false（不带 rate）。见 genrate.go。
// 测试通过 handleSessionUpdate 喂 chunk，用 _meta.agentTimestampMs /
// streamStartMs 控制时间戳（ts < 0 时不带 _meta → 回退 host 时间）。

// genRateFeed 构造一个 agent_message_chunk 的 handleSessionUpdate 输入。
// ss 为 _meta.streamStartMs（<0 时不带 → 回退口径）。
func genRateFeed(sid, text string, ts int64, ss int64) map[string]any {
	params := map[string]any{
		"sessionId": sid,
		"update": map[string]any{
			"sessionUpdate": "agent_message_chunk",
			"content":       map[string]any{"type": "text", "text": text},
		},
	}
	if ts >= 0 {
		meta := map[string]any{"agentTimestampMs": float64(ts)}
		if ss >= 0 {
			meta["streamStartMs"] = float64(ss)
		}
		params["_meta"] = meta
	}
	return params
}

// waitGenRate 扫描订阅通道直到出现 gen_rate 事件（忽略其它事件）。
func waitGenRate(t *testing.T, ch chan Event, timeout time.Duration) Event {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		select {
		case ev := <-ch:
			if ev["type"] == "gen_rate" {
				return ev
			}
		case <-time.After(time.Millisecond):
		}
	}
	return nil
}

// collectGenRates 在窗口内收集所有 gen_rate 事件（顺带排空通道）。
func collectGenRates(t *testing.T, ch chan Event, window time.Duration) []Event {
	t.Helper()
	var out []Event
	deadline := time.Now().Add(window)
	for time.Now().Before(deadline) {
		select {
		case ev := <-ch:
			if ev["type"] == "gen_rate" {
				out = append(out, ev)
			}
		case <-time.After(2 * time.Millisecond):
		}
	}
	return out
}

// 等间隔 chunk（10 字符 / 250ms）→ 段累计吞吐稳定。
// 首包只打钟：t=1000/1250 不发布；t=1500 起 20 字符 / 500ms = 40。
func TestGenRateChunkSequenceRates(t *testing.T) {
	b := NewBridge(GrokConfig{Bin: "/nonexistent/grok"})
	ch, unsub := b.Subscribe()
	defer unsub()
	text := strings.Repeat("a", 10) // 10 字符
	for _, ts := range []int64{1000, 1250, 1500, 1750} {
		b.handleSessionUpdate(genRateFeed("s1", text, ts, -1))
	}
	rates := collectGenRates(t, ch, 150*time.Millisecond)
	// t=1500/1750 发布 → 2 条
	if len(rates) < 2 {
		t.Fatalf("gen_rate events = %d, want ≥2", len(rates))
	}
	for _, ev := range rates {
		rate, _ := ev["rate"].(float64)
		// 累计：20/0.5=40 → 30/0.75=40（首包不进分子）
		if rate < 39.5 || rate > 40.5 {
			t.Errorf("rate = %v, want in [39.5, 40.5]（首包之后的累计吞吐）", rate)
		}
		if ev["active"] != true {
			t.Errorf("active = %v, want true", ev["active"])
		}
		if ev["sessionId"] != "s1" {
			t.Errorf("sessionId = %v, want s1", ev["sessionId"])
		}
	}
	// 首条 = 20 字符 / 500ms = 40 c/s
	if r0, _ := rates[0]["rate"].(float64); r0 < 39.5 || r0 > 40.5 {
		t.Errorf("first rate = %v, want ≈40（20 字符 / 500ms，不含首包）", r0)
	}
}

// burst：大 chunk 墙钟未满 500ms 不发布；过 500ms 后一次累计发布。
func TestGenRateBurstMergesIntoOnePublish(t *testing.T) {
	b := NewBridge(GrokConfig{Bin: "/nonexistent/grok"})
	ch, unsub := b.Subscribe()
	defer unsub()
	text := strings.Repeat("a", 48) // 48 字符
	b.handleSessionUpdate(genRateFeed("s1", text, 1000, -1))
	b.handleSessionUpdate(genRateFeed("s1", text, 1005, -1)) // elapsed 5 < 500
	if early := collectGenRates(t, ch, 50*time.Millisecond); len(early) != 0 {
		t.Fatalf("unexpected gen_rate before gate: %v", early)
	}
	// t=1500：墙钟 500ms，segEffMs=500，首包之后 96 字符 → 192 c/s
	b.handleSessionUpdate(genRateFeed("s1", text, 1500, -1))
	rates := collectGenRates(t, ch, 150*time.Millisecond)
	if len(rates) != 1 {
		t.Fatalf("gen_rate events = %d, want 1（门控后首次累计发布）", len(rates))
	}
	if ev := rates[0]; ev["active"] != true || ev["sessionId"] != "s1" {
		t.Errorf("event = %v, want active:true for s1", ev)
	}
	if r, _ := rates[0]["rate"].(float64); r < 190 || r > 194 {
		t.Errorf("rate = %v, want ≈192（96 字符 / 500ms，不含首包）", r)
	}
}

// seal：chunk 后跟 tool_call → active:false 且不带 rate（清除显示，只
// 在输出过程中显示）；新段首包门控再次生效。
func TestGenRateSealOnToolCall(t *testing.T) {
	b := NewBridge(GrokConfig{Bin: "/nonexistent/grok"})
	ch, unsub := b.Subscribe()
	defer unsub()
	text := strings.Repeat("a", 48)
	b.handleSessionUpdate(genRateFeed("s1", text, 1000, -1))
	b.handleSessionUpdate(genRateFeed("s1", text, 1600, -1)) // 600ms ≥500 → 发布
	live := waitGenRate(t, ch, time.Second)
	if live == nil {
		t.Fatal("no live gen_rate event after chunk")
	}
	b.handleSessionUpdate(map[string]any{
		"sessionId": "s1",
		"update":    map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t-1"},
	})
	sealEv := waitGenRate(t, ch, time.Second)
	if sealEv == nil {
		t.Fatal("no seal gen_rate event after tool_call")
	}
	if sealEv["active"] != false {
		t.Errorf("active = %v, want false", sealEv["active"])
	}
	if sealEv["sessionId"] != "s1" {
		t.Errorf("sessionId = %v, want s1", sealEv["sessionId"])
	}
	// 清除语义：seal 事件不带 rate（前端据此清掉速率显示）。
	if _, has := sealEv["rate"]; has {
		t.Errorf("seal event must carry no rate, got %v", sealEv["rate"])
	}
	if extra := collectGenRates(t, ch, 100*time.Millisecond); len(extra) != 0 {
		t.Fatalf("unexpected gen_rate events after seal: %v", extra)
	}
	b.handleSessionUpdate(genRateFeed("s1", strings.Repeat("a", 10), 2000, -1))
	if extra := collectGenRates(t, ch, 100*time.Millisecond); len(extra) != 0 {
		t.Errorf("unexpected gen_rate after seal + first chunk: %v", extra)
	}
}

// 多会话隔离：A/B 各自累计，互不影响。
func TestGenRateSessionIsolation(t *testing.T) {
	b := NewBridge(GrokConfig{Bin: "/nonexistent/grok"})
	ch, unsub := b.Subscribe()
	defer unsub()
	big := strings.Repeat("a", 48) // 48 字符
	small := strings.Repeat("a", 10)
	// A：两包间隔 600ms → 第二包 48 字符 / 0.6s = 80 c/s（首包不进分子）
	b.handleSessionUpdate(genRateFeed("A", big, 1000, -1))
	b.handleSessionUpdate(genRateFeed("A", big, 1600, -1))
	evA := waitGenRate(t, ch, time.Second)
	if evA == nil || evA["sessionId"] != "A" {
		t.Fatalf("A live event = %v, want sessionId A", evA)
	}
	if rateA, _ := evA["rate"].(float64); rateA < 78 || rateA > 82 {
		t.Errorf("A rate = %v, want ≈80（48 字符 / 600ms，不含首包）", rateA)
	}
	// B：间隔 500ms → 10 字符 / 0.5s = 20
	b.handleSessionUpdate(genRateFeed("B", small, 1000, -1))
	b.handleSessionUpdate(genRateFeed("B", small, 1500, -1))
	evB := waitGenRate(t, ch, time.Second)
	if evB == nil || evB["sessionId"] != "B" {
		t.Fatalf("B event = %v, want sessionId B", evB)
	}
	if rateB, _ := evB["rate"].(float64); rateB < 19 || rateB > 21 {
		t.Errorf("B rate = %v, want ≈20（10 字符 / 500ms，不含首包）", rateB)
	}
	b.handleSessionUpdate(map[string]any{
		"sessionId": "A",
		"update":    map[string]any{"sessionUpdate": "tool_call"},
	})
	sealA := waitGenRate(t, ch, time.Second)
	if sealA == nil || sealA["sessionId"] != "A" || sealA["active"] != false {
		t.Fatalf("A seal = %v, want active:false for A", sealA)
	}
	// 清除语义：seal 事件不带 rate（不冻结终值）。
	if _, has := sealA["rate"]; has {
		t.Errorf("A seal event must carry no rate, got %v", sealA["rate"])
	}
}

// 无 _meta（回退 host 时间）：喂数据后仍有 gen_rate 事件。
func TestGenRateFallsBackToHostTime(t *testing.T) {
	b := NewBridge(GrokConfig{Bin: "/nonexistent/grok"})
	ch, unsub := b.Subscribe()
	defer unsub()
	text := strings.Repeat("a", 48)
	for i := 0; i < 8; i++ {
		b.handleSessionUpdate(genRateFeed("s1", text, -1, -1))
		time.Sleep(80 * time.Millisecond) // 推过 500ms 门控
	}
	ev := waitGenRate(t, ch, time.Second)
	if ev == nil {
		t.Fatal("no gen_rate event without _meta.agentTimestampMs")
	}
	if ev["active"] != true {
		t.Errorf("active = %v, want true", ev["active"])
	}
}

// user_message_chunk → 静默复位；新段首包门控重新生效。
func TestGenRateResetOnUserMessage(t *testing.T) {
	b := NewBridge(GrokConfig{Bin: "/nonexistent/grok"})
	ch, unsub := b.Subscribe()
	defer unsub()
	big := strings.Repeat("a", 48)
	small := strings.Repeat("a", 10)
	b.handleSessionUpdate(genRateFeed("s1", big, 1000, -1))
	b.handleSessionUpdate(genRateFeed("s1", big, 1600, -1))
	if ev := waitGenRate(t, ch, time.Second); ev == nil || ev["active"] != true {
		t.Fatal("no live gen_rate before reset")
	}
	b.handleSessionUpdate(map[string]any{
		"sessionId": "s1",
		"update": map[string]any{
			"sessionUpdate": "user_message_chunk",
			"content":       map[string]any{"type": "text", "text": "hi"},
		},
	})
	b.handleSessionUpdate(genRateFeed("s1", small, 2000, -1))
	if ev := collectGenRates(t, ch, 100*time.Millisecond); len(ev) != 0 {
		t.Fatalf("unexpected gen_rate after reset + first chunk: %v", ev)
	}
	// 间隔 500ms → 第二包 10 字符 / 0.5s = 20
	b.handleSessionUpdate(genRateFeed("s1", small, 2500, -1))
	ev := waitGenRate(t, ch, time.Second)
	if ev == nil {
		t.Fatal("no gen_rate after reset + second chunk")
	}
	if rate, _ := ev["rate"].(float64); rate < 19 || rate > 21 {
		t.Errorf("rate = %v, want ≈20", rate)
	}
}

// 节流：同段内 250ms 内至多一条 active:true。
func TestGenRateThrottle(t *testing.T) {
	b := NewBridge(GrokConfig{Bin: "/nonexistent/grok"})
	ch, unsub := b.Subscribe()
	defer unsub()
	text := strings.Repeat("a", 48)
	// t=1000 门控；t=1500 首次；t=1600/1700 节流；t=1750 距 1500≥250 再发
	for _, ts := range []int64{1000, 1500, 1600, 1700, 1750} {
		b.handleSessionUpdate(genRateFeed("s1", text, ts, -1))
	}
	rates := collectGenRates(t, ch, 150*time.Millisecond)
	if len(rates) != 2 {
		t.Fatalf("gen_rate events = %d, want 2（250ms 节流）", len(rates))
	}
	for _, ev := range rates {
		if ev["active"] != true {
			t.Errorf("event = %v, want active:true", ev)
		}
	}
}

// ── agent 路径（_meta.streamStartMs）：速率 = 流起点之后全部字符（含
// 首包）/ 墙钟。真实验证（14 回合会话，102 个流）：Grok 的流是「一整
// 段 thought 一大包 + 2ms 后小尾巴」结构，旧 gap 口径 76% 段无发布、
// 发布值 35–600 乱跳；新口径 102/102 段可算、中位 204 c/s 稳定。

// 真实流形态：thought 759 字符 @7507（ss=5441）→ message 43 字符
// @7509（2ms burst）→ 后续包。首包即发布：759/2.066s ≈ 367 c/s；
// burst 包被节流，累计 802/2.068s ≈ 388（不发布）。
func TestGenRateAgentPathStreamStartCumulative(t *testing.T) {
	b := NewBridge(GrokConfig{Bin: "/nonexistent/grok"})
	ch, unsub := b.Subscribe()
	defer unsub()
	b.handleSessionUpdate(genRateFeed("s1", strings.Repeat("a", 759), 7507, 5441))
	ev := waitGenRate(t, ch, time.Second)
	if ev == nil {
		t.Fatal("no gen_rate on first chunk (wall=2066ms ≥500)")
	}
	if r, _ := ev["rate"].(float64); r < 360 || r > 375 {
		t.Errorf("first rate = %v, want ≈367（759 字符 / 2066ms，含首包）", r)
	}
	// 2ms burst 尾巴：被 250ms 节流挡住（不发布、不跳动）。
	b.handleSessionUpdate(genRateFeed("s1", strings.Repeat("a", 43), 7509, 5441))
	if ev := collectGenRates(t, ch, 100*time.Millisecond); len(ev) != 0 {
		t.Fatalf("burst chunk must be throttled: %v", ev)
	}
	// 下一包（493ms 后）：累计 812 字符 / 2559ms ≈ 317 c/s。
	b.handleSessionUpdate(genRateFeed("s1", strings.Repeat("a", 10), 8000, 5441))
	ev = waitGenRate(t, ch, time.Second)
	if ev == nil {
		t.Fatal("no gen_rate after third chunk")
	}
	if r, _ := ev["rate"].(float64); r < 310 || r > 325 {
		t.Errorf("cumulative rate = %v, want ≈317（812 字符 / 2559ms）", r)
	}
}

// turn_completed / response_completed → active:false 且不带 rate（清除
// 速率显示；不做回合末冻结）。
func TestGenRateSealOnTurnCompletedClearsRate(t *testing.T) {
	for _, kind := range []string{"turn_completed", "response_completed"} {
		t.Run(kind, func(t *testing.T) {
			b := NewBridge(GrokConfig{Bin: "/nonexistent/grok"})
			ch, unsub := b.Subscribe()
			defer unsub()
			text := strings.Repeat("a", 48) // 48 字符
			// t=1000 门控；t=1600：48/0.6=80；t=1900：96/0.9≈107
			b.handleSessionUpdate(genRateFeed("s1", text, 1000, -1))
			b.handleSessionUpdate(genRateFeed("s1", text, 1600, -1))
			live := waitGenRate(t, ch, time.Second)
			if live == nil {
				t.Fatal("no first live gen_rate")
			}
			b.handleSessionUpdate(genRateFeed("s1", text, 1900, -1))
			live2 := waitGenRate(t, ch, time.Second)
			if live2 == nil {
				t.Fatal("no second live gen_rate")
			}
			b.handleSessionUpdate(map[string]any{
				"sessionId": "s1",
				"update":    map[string]any{"sessionUpdate": kind},
			})
			sealEv := waitGenRate(t, ch, time.Second)
			if sealEv == nil {
				t.Fatal("no seal gen_rate after " + kind)
			}
			if sealEv["active"] != false {
				t.Errorf("active = %v, want false", sealEv["active"])
			}
			// 清除语义：seal 事件不带 rate（前端据此清掉速率显示）。
			if _, has := sealEv["rate"]; has {
				t.Errorf("seal event must carry no rate, got %v", sealEv["rate"])
			}
		})
	}
}
