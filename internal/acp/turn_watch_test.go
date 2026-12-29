package acp

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

// turn_watch_test.go — Busy 的观察腿（agent 事件流派生的回合态）。
//
// 回归的原始事故：一个回合跑过 promptTimeout（30 分钟）后，host 的
// session/prompt RPC 超时返回，releaseBusy 把 busyCount 清零、会话翻成
// idle，而 agent 还在同一个回合里干活——session 列表于是永远显示空闲。
// 修法是把"有没有回合在飞"改为两条腿的投影：host 自己发出的 prompt 计数
// （busyCount）+ 从 session/update 流观察到的回合（Bridge.turns）。

// feedUpdate drives one session/update envelope through the real stdin
// parsing path (the same entry the agent reader goroutine uses).
func feedUpdate(t *testing.T, b *Bridge, sid, kind string) {
	t.Helper()
	feedUpdateFields(t, b, sid, kind, nil)
}

// feedUpdateFields is feedUpdate with extra `update` payload fields, for the
// kinds whose evidence depends on their own content (retry_state's `type`).
func feedUpdateFields(t *testing.T, b *Bridge, sid, kind string, fields map[string]any) {
	t.Helper()
	update := map[string]any{
		kSessionUpdate: kind,
		kContent:       map[string]any{kType: "text", "text": "x"},
	}
	for k, v := range fields {
		update[k] = v
	}
	msg := map[string]any{
		kJSONRPC: "2.0",
		kMethod:  "session/update",
		kParams: map[string]any{
			kSessionID: sid,
			kUpdate:    update,
		},
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		t.Fatalf("marshal update: %v", err)
	}
	b.handleStdoutLine(raw)
}

// statusOf pulls one session row out of a ListSessions result.
func statusOf(t *testing.T, sessions []any, sid string) map[string]any {
	t.Helper()
	for _, it := range sessions {
		m, _ := it.(map[string]any)
		if m[kSessionID] == sid {
			st, _ := m["status"].(map[string]any)
			if st == nil {
				t.Fatalf("session %s carries no status: %v", sid, m)
			}
			return st
		}
	}
	t.Fatalf("session %s missing from list: %v", sid, sessions)
	return nil
}

// 观察腿的正题：host 的 prompt 计数因传输失败（超时）释放后，仍在流式输出
// 的会话必须保持 busy；回合真正结束（turn_completed）才翻回 idle。
func TestObservedTurnSurvivesPromptTimeout(t *testing.T) {
	b, _ := metaReadyBridge(t)
	sub, unsub := b.Subscribe()
	defer unsub()

	feedUpdate(t, b, "s1", "agent_message_chunk")
	b.mu.Lock()
	s := b.sessions["s1"]
	if !s.Busy || s.State() != "active" {
		b.mu.Unlock()
		t.Fatalf("after chunk: busy=%v state=%s, want busy/active", s.Busy, s.State())
	}
	if s.LastActiveAt == 0 {
		b.mu.Unlock()
		t.Fatal("chunk did not refresh LastActiveAt")
	}
	// 模拟 promptTimeout 到期的那条腿：busyCount 归零，回合本身没结束。
	s.busyCount = 1
	b.mu.Unlock()

	b.releaseBusy(s, "s1", false) // transport failure: the turn is not over
	b.mu.Lock()
	if !s.Busy || s.State() != "active" {
		b.mu.Unlock()
		t.Fatalf("after timeout release: busy=%v state=%s, want still active", s.Busy, s.State())
	}
	b.mu.Unlock()

	// 事件纪律：idle→busy 翻转只广播一次，之后的 release/update 不得再刷。
	if n := countEvents(sub, "sessions_changed"); n != 1 {
		t.Errorf("open flip → %d sessions_changed, want 1", n)
	}

	feedUpdate(t, b, "s1", "turn_completed")
	b.mu.Lock()
	if s.Busy || s.State() != "idle" {
		b.mu.Unlock()
		t.Fatalf("after turn_completed: busy=%v state=%s, want idle", s.Busy, s.State())
	}
	b.mu.Unlock()

	if n := countEvents(sub, "sessions_changed"); n != 1 {
		t.Errorf("busy→idle flip → %d sessions_changed, want 1", n)
	}
}

// 反题：agent 明确答复了 session/prompt（回合真的结束）时，releaseBusy 必须
// 连观察腿一并收口，会话回到 idle——不得留下永久 running。
func TestReleaseWithTurnEndedClearsObserved(t *testing.T) {
	b, _ := metaReadyBridge(t)
	feedUpdate(t, b, "s1", "agent_message_chunk")

	b.mu.Lock()
	s := b.sessions["s1"]
	s.busyCount = 1
	b.mu.Unlock()

	b.releaseBusy(s, "s1", true)

	b.mu.Lock()
	defer b.mu.Unlock()
	if s.Busy {
		t.Error("session still busy after an answered prompt — observed turn leaked")
	}
	if w := b.turns["s1"]; w != nil && w.open {
		t.Error("observed turn still open after an answered prompt")
	}
}

// 只有执行类 kind 算回合证据。会话元数据（改模型、标题、可用命令）与
// usage_update（也在回合末尾出现）都不得把空闲会话点成 running——假 busy
// 需要终态事件或过期才能消，代价比假 idle 高。
//
// memory_flush_* 与 workflow_updated 是回合收尾 / 面板状态的回放：实测都会
// 在 turn_completed 之后到达（workflow_updated 甚至滞后数天），收进来就等于
// 把刚合上的观察腿重新张开，而它们再没有终态事件，会话只能等 30 分钟过期。
func TestObservedTurnKindGating(t *testing.T) {
	b, _ := metaReadyBridge(t)

	for _, kind := range []string{
		"config_option_update", "current_mode_update", "available_commands_update",
		"session_info_update", "usage_update", "task_completed", "model_changed",
		"memory_flush_started", "memory_flush_completed", "workflow_updated",
		"some_future_unmodelled_kind",
	} {
		feedUpdate(t, b, "s1", kind)
		b.mu.Lock()
		busy := b.sessions["s1"].Busy
		b.mu.Unlock()
		if busy {
			t.Errorf("kind %q armed the observed turn — want ignored", kind)
		}
	}

	for _, kind := range []string{"tool_call", "agent_thought_chunk", "plan"} {
		b.mu.Lock()
		delete(b.turns, "s1")
		b.sessions["s1"].Busy = false
		b.mu.Unlock()

		feedUpdate(t, b, "s1", kind)
		b.mu.Lock()
		busy := b.sessions["s1"].Busy
		b.mu.Unlock()
		if !busy {
			t.Errorf("kind %q did not arm the observed turn — want active", kind)
		}
	}
}

// 事故复刻：一轮正常结束（turn_completed 已经合上观察腿）之后，agent 还会
// 补一条回合收尾的记忆刷新。刷新不是执行证据，不得把会话重新点成 active。
func TestMemoryFlushAfterTurnEndStaysIdle(t *testing.T) {
	b, _ := metaReadyBridge(t)

	feedUpdate(t, b, "s1", "tool_call")
	feedUpdate(t, b, "s1", "turn_completed")

	b.mu.Lock()
	turnedIdle := !b.sessions["s1"].Busy
	b.mu.Unlock()
	if !turnedIdle {
		t.Fatal("turn_completed did not close the observed turn — fixture is broken")
	}

	feedUpdate(t, b, "s1", "memory_flush_started")
	feedUpdate(t, b, "s1", "memory_flush_completed")

	b.mu.Lock()
	s := b.sessions["s1"]
	busy, state := s.Busy, s.State()
	open := b.turns["s1"] != nil && b.turns["s1"].open
	b.mu.Unlock()
	if busy || state != "idle" || open {
		t.Errorf("memory flush after turn end: busy=%v state=%s observedTurnOpen=%v, want idle", busy, state, open)
	}
}

// workflow_updated 是每个运行的状态回放：同一个 run 的 complete/cancelled
// 会被重复广播，实测有滞后数天才到达的。回合结束后再来一条不得重开观察腿
// （打开就等于把面板状态当成执行证据，会话要空转 30 分钟）。
func TestWorkflowUpdatedAfterTurnEndStaysIdle(t *testing.T) {
	b, _ := metaReadyBridge(t)

	feedUpdate(t, b, "s1", "tool_call")
	feedUpdate(t, b, "s1", "turn_completed")

	feedUpdateFields(t, b, "s1", "workflow_updated", map[string]any{
		"run_id": "wf_1", "name": "review", "status": "complete",
	})

	b.mu.Lock()
	s := b.sessions["s1"]
	busy, state := s.Busy, s.State()
	open := b.turns["s1"] != nil && b.turns["s1"].open
	b.mu.Unlock()
	if busy || state != "idle" || open {
		t.Errorf("workflow replay after turn end: busy=%v state=%s observedTurnOpen=%v, want idle", busy, state, open)
	}
}

// retry_state 的证据价值取决于它自己的 type：retrying 表示一次推理尝试
// 正在飞（回合在跑），failed / exhausted 是这次尝试的终态——agent 在回合
// 已经结束之后补发它们（实测 33 个回合如此），不得重开观察腿。
func TestRetryStateEvidenceDependsOnType(t *testing.T) {
	for _, tc := range []struct {
		typ  string
		arms bool
	}{
		{"retrying", true},
		{"failed", false},
		{"exhausted", false},
		// 未知/缺省形态不是"已终结"的证据，保持原行为（也张开回合）；将来
		// 若出现新的终结型 type，要像 failed/exhausted 一样列进排除项。
		{"", true},
	} {
		t.Run("type="+tc.typ, func(t *testing.T) {
			b, _ := metaReadyBridge(t)
			feedUpdateFields(t, b, "s1", "retry_state", map[string]any{kType: tc.typ})
			b.mu.Lock()
			busy := b.sessions["s1"].Busy
			b.mu.Unlock()
			if busy != tc.arms {
				t.Errorf("retry_state type=%q armed=%v, want %v", tc.typ, busy, tc.arms)
			}
		})
	}

	// 复刻现场：终态 retry_state 出现在 turn_completed 之后。
	b, _ := metaReadyBridge(t)
	feedUpdate(t, b, "s1", "tool_call")
	feedUpdate(t, b, "s1", "turn_completed")
	feedUpdateFields(t, b, "s1", "retry_state", map[string]any{
		kType: "failed", "errorType": "serialization", "message": "missing field `id`",
	})
	b.mu.Lock()
	s := b.sessions["s1"]
	busy, state := s.Busy, s.State()
	b.mu.Unlock()
	if busy || state != "idle" {
		t.Errorf("terminal retry_state after turn end: busy=%v state=%s, want idle", busy, state)
	}
}

// 等待用户输入本身就是"回合在飞"的证据：State() 只在 busy 时才报 awaiting，
// 超时释放后到达的权限请求此前会被直接显示成 idle。
func TestAwaitingInputArmsObservedTurn(t *testing.T) {
	b, _ := metaReadyBridge(t)

	request := &clientRequest{SessionID: "s1", kind: "permission"}
	b.setSessionAwaiting(request, true)

	b.mu.Lock()
	s := b.sessions["s1"]
	state := s.State()
	last := s.LastActiveAt
	b.mu.Unlock()
	if state != "awaiting" {
		t.Fatalf("state = %s, want awaiting (busy leg was empty before the prompt)", state)
	}
	if last == 0 {
		t.Error("awaiting did not refresh LastActiveAt")
	}

	// 用户答完不等于回合结束——agent 还要继续跑，所以观察腿保持张开，
	// 直到 turn_completed 才收口。
	b.setSessionAwaiting(request, false)
	b.mu.Lock()
	if !s.Busy || s.State() != "active" {
		b.mu.Unlock()
		t.Fatalf("after the interaction resolved: busy=%v state=%s, want still active", s.Busy, s.State())
	}
	b.mu.Unlock()

	feedUpdate(t, b, "s1", "turn_completed")
	b.mu.Lock()
	if s.Busy || s.State() != "idle" {
		b.mu.Unlock()
		t.Fatalf("after turn_completed: busy=%v state=%s, want idle", s.Busy, s.State())
	}
	b.mu.Unlock()
}

// roster 外的会话（agent 列表里有、本进程从未 create/load）此前被硬编码成
// idle；现在按观察到的回合上报。
func TestListSessionsObservedForUnrosteredSession(t *testing.T) {
	b, _ := metaReadyBridge(t)
	b.cfg.GrokHome = t.TempDir()
	feedUpdate(t, b, "s2", "agent_message_chunk")
	for _, id := range []string{"s1", "s2"} {
		writeCatalogSummary(t, b.grokHome(), "/ws", id, nil)
	}
	sessions, _, _, err := b.ListSessions(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	live := statusOf(t, sessions, "s1")
	if live["state"] != "idle" || live["busy"] != false {
		t.Errorf("rostered idle session = %v, want state=idle busy=false", live)
	}
	foreign := statusOf(t, sessions, "s2")
	if foreign["state"] != "active" || foreign["busy"] != true {
		t.Errorf("unrostered running session = %v, want state=active busy=true", foreign)
	}
	if seen, _ := foreign["lastActiveAt"].(int64); seen == 0 {
		t.Errorf("unrostered running session carries no lastActiveAt: %v", foreign)
	}
}

// 观察腿的兜底：只开了口、再没有任何 update 也永远等不到终态事件的回合，
// 超过 turnStaleAfter 后按 idle 上报（等待用户输入的除外），并且 host 自己
// 还在等的 prompt 计数不受影响。
func TestStaleObservedTurnExpires(t *testing.T) {
	b, _ := metaReadyBridge(t)
	stale := time.Now().Add(-turnStaleAfter - time.Minute).UnixMilli()

	b.mu.Lock()
	b.turns["s1"] = &observedTurn{open: true, seenAt: stale}
	b.sessions["s1"].Busy = true
	// 等用户输入的会话：agent 沉默是合法的，不得按过期处理。
	b.turns["s2"] = &observedTurn{open: true, seenAt: stale}
	b.sessions["s2"] = &SessionState{SessionID: "s2", Cwd: "/ws", Busy: true, AwaitingInput: true}
	// host 自己还在等 prompt 应答：观察腿过期也不能让 busyCount 那条腿失效。
	b.turns["s3"] = &observedTurn{open: true, seenAt: stale}
	b.sessions["s3"] = &SessionState{SessionID: "s3", Cwd: "/ws", Busy: true, busyCount: 1}
	// 已关闭但过期的条目应当被回收，map 不会无界增长。
	b.turns["s4"] = &observedTurn{open: false, seenAt: stale}
	b.mu.Unlock()

	if state := b.HostSummary(); !state.Busy {
		t.Fatal("heartbeat lost sessions awaiting input or a prompt reply")
	}
	b.mu.Lock()
	_, keepsTurn := b.turns["s4"]
	st1 := b.sessions["s1"]
	st2 := b.sessions["s2"]
	st3 := b.sessions["s3"]
	b.mu.Unlock()

	if keepsTurn {
		t.Error("stale closed entry not pruned from the observed-turn map")
	}
	if st1.Busy {
		t.Error("stale observed turn still busy — want expired to idle")
	}
	if !st2.Busy {
		t.Error("awaiting-input session expired — a turn waiting on the user is not silent")
	}
	if !st3.Busy {
		t.Error("host-driven prompt in flight was cleared by the observed-leg expiry")
	}
}

// busy→idle / idle→busy 之外的 update 不得刷屏：一条 sessions_changed 对应
// 一次真实翻转。
func TestObservedTurnBroadcastsOnlyOnFlip(t *testing.T) {
	b, _ := metaReadyBridge(t)
	sub, unsub := b.Subscribe()
	defer unsub()

	for i := 0; i < 5; i++ {
		feedUpdate(t, b, "s1", "agent_message_chunk")
	}
	if n := countEvents(sub, "sessions_changed"); n != 1 {
		t.Errorf("5 chunks → %d sessions_changed, want 1 (open only)", n)
	}
	feedUpdate(t, b, "s1", "turn_completed")
	if n := countEvents(sub, "sessions_changed"); n != 1 {
		t.Errorf("chunk→turn_completed → %d sessions_changed, want 1 (close only)", n)
	}
	feedUpdate(t, b, "s1", "plan")
	feedUpdate(t, b, "s1", "tool_call")
	if n := countEvents(sub, "sessions_changed"); n != 1 {
		t.Errorf("mid-turn updates → %d sessions_changed, want none beyond the two flips", n)
	}
}

// countEvents drains the subscription and counts events of a type.
func countEvents(sub chan Event, typ string) int {
	n := 0
	for {
		select {
		case ev := <-sub:
			if ev[kType] == typ {
				n++
			}
		default:
			return n
		}
	}
}

// firstEvent drains the subscription and returns the first event of a type.
func firstEvent(sub chan Event, typ string) (Event, bool) {
	for {
		select {
		case ev := <-sub:
			if ev[kType] == typ {
				return ev, true
			}
		default:
			return nil, false
		}
	}
}

// resolveLineWithError answers the n-th request the bridge wrote with a
// JSON-RPC error — resolveLine's error twin.
func resolveLineWithError(t *testing.T, b *Bridge, w *recordingStdin, n int, agentErr error) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		w.mu.Lock()
		have := len(w.lines) > n
		var msg map[string]any
		if have {
			_ = json.Unmarshal(w.lines[n], &msg)
		}
		w.mu.Unlock()
		if have {
			id, _ := msg["id"].(float64)
			if id == 0 {
				t.Fatalf("line %d carries no JSON-RPC id: %v", n, msg)
			}
			if ch, ok := b.pending.LoadAndDelete(idKey(id)); ok {
				ch.(chan rpcResult) <- rpcResult{err: agentErr}
				return
			}
			t.Fatalf("line %d (id %v) is no longer pending", n, id)
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("bridge never wrote line", n)
}

// promptTimeout 撞上一个还在正常输出的回合时，错误不得上事件流：前端收到
// 带 sessionId 的 error 会收口当前流、往 scrollback 塞一条带「重启 agent」
// 按钮的错误行——而重启会真的杀掉那个健康在跑的回合。
func TestPromptBudgetTimeoutOnLiveTurnIsNotSurfaced(t *testing.T) {
	b, _ := metaReadyBridge(t)
	sub, unsub := b.Subscribe()
	defer unsub()

	feedUpdate(t, b, "s1", "agent_message_chunk")
	countEvents(sub, "sessions_changed") // 张开回合的那一次翻转，不计入本测试

	if b.reportPromptFailure("s1", "", errors.New("session/prompt 超时")) {
		t.Error("prompt-budget timeout on a streaming turn was surfaced as a turn error")
	}
	if ev, ok := firstEvent(sub, kError); ok {
		t.Errorf("live channel carried an unexpected error event: %v", ev)
	}
	b.mu.Lock()
	busy := b.sessions["s1"].Busy
	b.mu.Unlock()
	if !busy {
		t.Error("suppressed failure must not change the session state — want still active")
	}
}

// 反例：agent 静默（观察腿过期或根本没有）时的传输失败必须照报，否则真卡死
// 的回合就没人告知了。
func TestSilentTransportFailureStillSurfaced(t *testing.T) {
	b, _ := metaReadyBridge(t)
	sub, unsub := b.Subscribe()
	defer unsub()

	if !b.reportPromptFailure("s1", "", errors.New("session/prompt 超时")) {
		t.Error("timeout with no agent activity at all was suppressed — want reported")
	}
	ev, ok := firstEvent(sub, kError)
	if !ok {
		t.Fatal("no error event on the live channel")
	}
	if ev["source"] != "transport" {
		t.Errorf("error source = %v, want transport", ev["source"])
	}
	if ev[kSessionID] != "s1" {
		t.Errorf("error sessionId = %v, want s1", ev[kSessionID])
	}

	// 观察腿张着但已静默超过 turnLivenessWindow：等同卡死，照报。
	b.mu.Lock()
	b.turns["s2"] = &observedTurn{open: true, seenAt: time.Now().Add(-turnLivenessWindow - time.Minute).UnixMilli()}
	b.mu.Unlock()
	if !b.reportPromptFailure("s2", "", errors.New("session/prompt 超时")) {
		t.Error("timeout after a long silent turn was suppressed — want reported")
	}
}

func TestPromptOwnershipRejection(t *testing.T) {
	b, _ := metaReadyBridge(t)
	sub, unsub := b.Subscribe()
	defer unsub()
	b.reportPromptFailure("s1", "", &RPCError{Kind: "session_in_use", Code: -32603, Msg: "Internal error"})
	ev, ok := firstEvent(sub, kError)
	if !ok || ev[kSessionID] != "s1" || ev["code"] != "session_in_use" || ev["source"] != "agent" {
		t.Fatal(ev)
	}
}

// agent 自己回了错误（进程活着、拒绝了回合）时，即便回合正在输出也必须上
// 事件流——那是真失败。走完整 PromptWithOpts 路径验证接线。
func TestAgentRejectedPromptAlwaysSurfaced(t *testing.T) {
	b, w := metaReadyBridge(t)
	sub, unsub := b.Subscribe()
	defer unsub()
	ctx := context.Background()

	done := make(chan error, 1)
	go func() {
		_, _, err := b.PromptWithOpts(ctx, "s1", []ContentBlock{{kType: "text", "text": "hi"}}, PromptOpts{})
		done <- err
	}()
	waitLineCount(t, w, 1)
	// 回合已经在流式输出（prompt 送出时观察腿就已张开）。
	feedUpdate(t, b, "s1", "agent_message_chunk")
	resolveLineWithError(t, b, w, 0, &RPCError{Code: -32603, Msg: "Internal Error from the model API"})

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("prompt returned no error although the agent rejected the turn")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("prompt never resolved")
	}

	ev, ok := firstEvent(sub, kError)
	if !ok {
		t.Fatal("an agent-rejected turn produced no error event")
	}
	if ev["source"] != "agent" {
		t.Errorf("error source = %v, want agent", ev["source"])
	}
	b.mu.Lock()
	busy := b.sessions["s1"].Busy
	b.mu.Unlock()
	if busy {
		t.Error("session still busy after the agent answered with an error")
	}
}

// promptStall 看门狗：当底层 agent 一上来就彻底静默死锁时，在 stallTimeout 内提前熔断，
// 不必盲等 30 分钟。
func TestPromptStallWatchdogTriggersOnSilentAgent(t *testing.T) {
	oldTimeout := promptStallTimeout
	promptStallTimeout = 50 * time.Millisecond
	defer func() { promptStallTimeout = oldTimeout }()

	b, w := metaReadyBridge(t)
	sub, unsub := b.Subscribe()
	defer unsub()
	ctx := context.Background()

	done := make(chan error, 1)
	go func() {
		_, _, err := b.PromptWithOpts(ctx, "s1", []ContentBlock{{kType: "text", "text": "hi"}}, PromptOpts{})
		done <- err
	}()
	waitLineCount(t, w, 1)

	// agent 彻底静默（不发 update，不回 RPC）
	select {
	case err := <-done:
		if !errors.Is(err, ErrPromptStalled) {
			t.Fatalf("want ErrPromptStalled, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stall watchdog did not trigger in time")
	}

	ev, ok := firstEvent(sub, kError)
	if !ok {
		t.Fatal("stall watchdog produced no error event on live channel")
	}
	if ev["source"] != "transport" {
		t.Errorf("error source = %v, want transport", ev["source"])
	}
	if ev["message"] != ErrPromptStalled.Error() {
		t.Errorf("error message = %v, want %v", ev["message"], ErrPromptStalled.Error())
	}
	b.mu.Lock()
	busy := b.sessions["s1"].Busy
	b.mu.Unlock()
	if busy {
		t.Error("session still busy after stall watchdog triggered")
	}
}

// promptStall 看门狗解冻：只要底层 agent 有 update 到达（比如正常的流式输出或思考），
// 看门狗立刻解除，允许后续长任务正常运行。
func TestPromptStallWatchdogDisarmedOnActivity(t *testing.T) {
	oldTimeout := promptStallTimeout
	promptStallTimeout = 80 * time.Millisecond
	defer func() { promptStallTimeout = oldTimeout }()

	b, w := metaReadyBridge(t)
	_, unsub := b.Subscribe()
	defer unsub()
	ctx := context.Background()

	done := make(chan error, 1)
	go func() {
		_, _, err := b.PromptWithOpts(ctx, "s1", []ContentBlock{{kType: "text", "text": "hi"}}, PromptOpts{})
		done <- err
	}()
	waitLineCount(t, w, 1)

	// 收到 agent 的活动 update（如回显、思考或工具调用）
	time.Sleep(10 * time.Millisecond)
	feedUpdate(t, b, "s1", "user_message_chunk")

	// 睡眠超过 promptStallTimeout，看门狗已解除，不会误杀
	time.Sleep(120 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("stall watchdog triggered prematurely despite activity: %v", err)
	default:
	}

	// 正常应答 RPC
	resolveLine(t, b, w, 0, map[string]any{"stopReason": "end_turn"})
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("unexpected error on resolved prompt: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("prompt never resolved")
	}
}
