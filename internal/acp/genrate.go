package acp

import (
	"sync"
	"time"

	"github.com/AgentsHarness/capri-host/internal/genrate"
)

// genRateTracker 按 sessionId 分桶的生成速率估算器（每 session 一个
// genrate.Segment 状态机）。全部方法带锁；observe 返回应广播 gen_rate 事件
// 的速率与是否广播（live）；输出结束由调用方直接广播 active:false 清
// 除显示（无 seal 状态——收尾只是清段）。
type genRateTracker struct {
	mu    sync.Mutex
	bySid map[string]*genrate.Segment
}

func newGenRateTracker() *genRateTracker {
	return &genRateTracker{bySid: make(map[string]*genrate.Segment)}
}

// observe 观察新到的流式文本（调用方已保证 text 非空）。now 为时间戳
// （agent 侧或 host 到达），agentClock 标记 now 是否来自
// _meta.agentTimestampMs，streamStartMs 是 _meta.streamStartMs（当前流
// 起点；0 = 缺失，走 gap 回退口径）。返回应广播的速率与是否通过
// 250ms 节流；无有效速率 / 被节流时 ok=false（agent 累计口径下速率仍
// 已计入下一帧，无需 blend 回退）。
func (t *genRateTracker) observe(sid, text string, now int64, agentClock bool, streamStartMs int64) (rate float64, ok bool) {
	if sid == "" || text == "" {
		return 0, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.bySid[sid]
	if s == nil {
		s = genrate.New()
		t.bySid[sid] = s
	}
	return s.Observe(text, now, agentClock, streamStartMs)
}

// reset 静默复位 sid 的估算器（user_message_chunk 到达时）：清空段状态
// （新一轮从零开始）。节流时间戳保留——250ms 是 per-session 的线上约
// 束，不因复位重置。
func (t *genRateTracker) reset(sid string) {
	if sid == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if s := t.bySid[sid]; s != nil {
		s.Reset()
	}
}

// discard 删除 session 的整个分桶（会话关闭/删除时调用）；与 reset 不同，
// 不保留空段——防止 bySid 随历史会话 id 无界增长。
func (t *genRateTracker) discard(sid string) {
	if sid == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.bySid, sid)
}

// metaAgentTs 取 params._meta.agentTimestampMs（agent 生成侧墙钟 ms，
// float64）作为时间源，同时取 _meta.streamStartMs（当前 LLM 流起点，
// 用于 agent 累计口径的段时间零点）。返回的 bool 标记是否来自 agent
// 侧（false = 回退 host 到达时间——该口径保留 800ms 封顶等防攒包启发
// 式）；streamStartMs 缺失时返回 0（genrate.Segment 走 gap 回退口径）。
func metaAgentTs(params map[string]any) (ts int64, streamStartMs int64, agentClock bool) {
	if meta, ok := params["_meta"].(map[string]any); ok {
		if v, ok := asInt(meta["agentTimestampMs"]); ok {
			ss, _ := asInt(meta["streamStartMs"])
			return v, ss, true
		}
	}
	return time.Now().UnixMilli(), 0, false
}
