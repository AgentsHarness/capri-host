package genrate

import (
	"math"
	"strings"
	"testing"
)

// burst（2ms 间隙）不爆炸：瞬时速率被累计墙钟分母吸收，无近 2000 的
// 封顶值污染显示。
func TestGenRateAgentPathBurstNoExplosion(t *testing.T) {
	s := New()
	text := strings.Repeat("a", 48)
	rate, ok := s.Observe(text, 1000, true, 500) // wall=500 → 48/0.5=96
	if !ok || math.Abs(rate-96) > 2 {
		t.Fatalf("first rate = %v, want ≈96（48 字符 / 500ms，含首包）", rate)
	}
	if _, ok := s.Observe(text, 1002, true, 500); ok {
		t.Fatal("2ms burst must be throttled")
	}
	rate, ok = s.Observe(text, 1300, true, 500) // wall=800 → 144/0.8=180
	if !ok {
		t.Fatal("no publish on third chunk")
	}
	if math.Abs(rate-180) > 2 {
		t.Errorf("rate = %v, want ≈180（144 字符 / 800ms，无爆炸）", rate)
	}
}

func TestResetClearsPublishedRateAfterShortStream(t *testing.T) {
	s := New()
	if _, ok := s.Observe("reasoning", 1600, true, 1000); !ok {
		t.Fatal("first stream did not publish")
	}
	if _, ok := s.Observe("ok", 1900, true, 1800); ok {
		t.Fatal("short answer published before the gate")
	}
	if !s.Reset() || s.Reset() {
		t.Fatal("tool start must clear the previous rate exactly once")
	}
	if _, ok := s.Observe("throttled", 1800, true, 1100); ok || s.Reset() {
		t.Fatal("a throttled sample must not reactivate the display")
	}
}

// 单包段也能发布（旧 gap 口径下 102 段中 37 段是单包、整段无显示）：
// 首包字符的生成时长 = 首包时间 − streamStart，分子分母同时含首包。
func TestGenRateAgentPathSingleChunkPublishes(t *testing.T) {
	s := New()
	rate, ok := s.Observe(strings.Repeat("a", 759), 7507, true, 5441)
	if !ok {
		t.Fatal("single chunk with wall≥500ms must publish")
	}
	if math.Abs(rate-759/2.066) > 5 {
		t.Errorf("rate = %v, want ≈367.3（759 字符 / 2066ms）", rate)
	}
}

// 流起点变化（段未封口的新流）→ 重开段，按新流起点重新计时。
func TestGenRateAgentPathStreamChangeResets(t *testing.T) {
	s := New()
	rate, ok := s.Observe(strings.Repeat("a", 10), 5600, true, 5000) // 10/0.6≈16.7
	if !ok || math.Abs(rate-16.7) > 0.5 {
		t.Fatalf("first stream rate = %v, want ≈16.7", rate)
	}
	// 新流 ss=7000（未封口）：本 chunk 是新段首包，旧段作废。
	rate, ok = s.Observe(strings.Repeat("a", 20), 7700, true, 7000)
	if !ok {
		t.Fatal("new stream must open a fresh segment")
	}
	if math.Abs(rate-28.6) > 0.5 {
		t.Errorf("new stream rate = %v, want ≈28.6（20 字符 / 700ms，从新流起点计时）", rate)
	}
}

// agent 路径门控：墙钟（now − streamStart）< 500ms 不发布；满 500ms 后
// 首包字符即计入。
func TestGenRateAgentPathGateFromStreamStart(t *testing.T) {
	s := New()
	if _, ok := s.Observe(strings.Repeat("a", 10), 1200, true, 1000); ok {
		t.Fatal("must not publish before 500ms wall (200ms)")
	}
	rate, ok := s.Observe(strings.Repeat("a", 10), 1500, true, 1000)
	if !ok {
		t.Fatal("must publish at wall=500ms")
	}
	if math.Abs(rate-20/0.5) > 1 {
		t.Errorf("rate = %v, want ≈40（20 字符 / 500ms，含首包）", rate)
	}
}

// 回退口径段中途出现 agent 时钟 + streamStartMs → 切到 agent 口径。
func TestGenRateSwitchToAgentPathMidSegment(t *testing.T) {
	s := New()
	s.Observe(strings.Repeat("a", 48), 1000, false, 0) // host 时钟回退段首包
	// agent chunk 带 ss：切口径，按 agent 墙钟重新计时（本包即新段首包）。
	rate, ok := s.Observe(strings.Repeat("a", 10), 1600, true, 1000)
	if !ok {
		t.Fatal("switch chunk must publish on agent path")
	}
	if math.Abs(rate-10/0.6) > 0.5 {
		t.Errorf("switch rate = %v, want ≈16.7（10 字符 / 600ms）", rate)
	}
	rate, ok = s.Observe(strings.Repeat("a", 10), 2000, true, 1000)
	if !ok {
		t.Fatal("no publish after switch")
	}
	if math.Abs(rate-20/1.0) > 0.5 {
		t.Errorf("rate = %v, want ≈20（20 字符 / 1000ms）", rate)
	}
}

// 中途重开段必须清 ema：host 回退段已 blend（ema=96）→ 切 agent →
// 再丢 _meta 回回退段，若 ema 未清会粘上一段的值（96*0.8+20*0.2≈81
// 而不是 20）。
func TestGenRateReseedClearsEma(t *testing.T) {
	s := New()
	big := strings.Repeat("a", 48)
	s.Observe(big, 1000, false, 0)
	rate, ok := s.Observe(big, 1500, false, 0) // 48/0.5=96 → ema=96
	if !ok || math.Abs(rate-96) > 2 {
		t.Fatalf("fallback rate = %v, want ≈96", rate)
	}
	rate, ok = s.Observe(strings.Repeat("a", 10), 2000, true, 1500)
	if !ok || math.Abs(rate-10/0.5) > 0.5 {
		t.Fatalf("agent switch rate = %v, want ≈20", rate)
	}
	rate, ok = s.Observe(strings.Repeat("a", 10), 2500, true, 1500)
	if !ok || math.Abs(rate-20/1.0) > 0.5 {
		t.Fatalf("agent rate = %v, want ≈20", rate)
	}
	if _, ok := s.Observe(strings.Repeat("a", 10), 3000, false, 0); ok {
		t.Fatal("fallback first chunk must not publish")
	}
	rate, ok = s.Observe(strings.Repeat("a", 10), 3500, false, 0)
	if !ok {
		t.Fatal("no publish on fallback path after reseed")
	}
	if math.Abs(rate-20) > 1 {
		t.Errorf("rate = %v, want ≈20（reseed 必须清 ema，不能粘上一段的 96）", rate)
	}
}

// agent-ts 长 gap 不 800ms 封顶：第二包 10 字符 / 1500ms ≈ 6.67。
func TestGenRateAgentTsGapNotIdleCapped(t *testing.T) {
	s := New()
	text := strings.Repeat("a", 10) // 10 字符
	if _, ok := s.Observe(text, 1000, true, 0); ok {
		t.Fatal("first chunk must be pending (no publish)")
	}
	rate, ok := s.Observe(text, 2500, true, 0) // wall 1500ms ≥ 500
	if !ok {
		t.Fatal("gate must open on second chunk")
	}
	if math.Abs(rate-10/1.5) > 0.05 {
		t.Errorf("rate = %v, want ≈6.67（10 字符 / 1.5s，不含首包；非 800ms 封顶）", rate)
	}
}

// host 回退路径 800ms 空闲封顶：10 字符 / 0.8s = 12.5。
func TestGenRateFallbackKeepsIdleCap(t *testing.T) {
	s := New()
	text := strings.Repeat("a", 10) // 10 字符
	s.Observe(text, 1000, false, 0)
	rate, ok := s.Observe(text, 2500, false, 0)
	if !ok {
		t.Fatal("gate must open on second chunk")
	}
	if math.Abs(rate-10/0.8) > 0.05 {
		t.Errorf("rate = %v, want ≈12.5（10 字符 / 0.8s，不含首包，host 800ms 封顶）", rate)
	}
}

// 禁止 floor-only 首发；墙钟须 ≥500ms。
func TestGenRateNoFloorOnlyFirstPublish(t *testing.T) {
	s := New()
	big := strings.Repeat("a", 48) // 48 字符
	if _, ok := s.Observe(big, 1000, true, 0); ok {
		t.Fatal("large first chunk must not publish (no floor-only)")
	}
	if _, ok := s.Observe(big, 1000, true, 0); ok {
		t.Fatal("same-timestamp burst must not publish without effective ms")
	}
	// 120ms 仍不足 500ms 门控
	if _, ok := s.Observe(big, 1120, true, 0); ok {
		t.Fatal("must not publish before 500ms wall")
	}
	// 500ms → 首包之后 144 字符 / 0.5s = 288
	rate, ok := s.Observe(big, 1500, true, 0)
	if !ok {
		t.Fatal("must publish after wall ≥500ms with positive segEffMs")
	}
	// 后 3 包 × 48 = 144 字符 / 500ms
	if math.Abs(rate-288) > 3 {
		t.Errorf("rate = %v, want ≈288（144 字符 / 500ms，不含首包）", rate)
	}
}
