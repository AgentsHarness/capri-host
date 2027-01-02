package acp

import (
	"maps"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-hub/wire/events"
	"github.com/AgentsHarness/capri-hub/wire/session"
)

func withSessionUpdateTag(params map[string]any, kind string) map[string]any {
	out := make(map[string]any, len(params)+1)
	for k, v := range params {
		out[k] = v
	}
	out[kSessionUpdate] = kind
	return out
}

// Track live task deltas until the next complete background_tasks snapshot.
func (b *Bridge) observeTask(sid, kind string, fields map[string]any) {
	snapshot, _ := pick([]map[string]any{fields}, "task_snapshot", "taskSnapshot").(map[string]any)
	id, _ := pick([]map[string]any{snapshot, fields}, "task_id", "taskId").(string)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.idleSince = time.Now()
	s := b.sessions[sid]
	if s == nil || id == "" {
		return
	}
	if kind == taskEventCompleted {
		delete(s.liveTasks, id)
		return
	}
	if s.liveTasks == nil {
		s.liveTasks = make(map[string]bool)
	}
	s.liveTasks[id] = true
}

func updatePromptID(update, params map[string]any) string {
	inner, _ := update[kMeta].(map[string]any)
	outer, _ := params[kMeta].(map[string]any)
	for _, fields := range []map[string]any{update, inner, outer} {
		if id := fieldText(fields, "promptId", "prompt_id"); id != "" {
			return id
		}
	}
	return ""
}

// dispatchSessionUpdateKind routes one sessionUpdate `update` to its typed
// events. Returns whether the kind is modeled (handled): true → the caller
// must NOT emit the generic session_notification (FE 消费 typed 事件);
// false → the kind is unmodeled and the caller emits the generic
// session_notification as the forward-compat carrier (compaction_checkpoint
// / rewind_marker / unknown 及未来任何新 kind). Shared by BOTH sessionUpdate
// carriers — the official session/update envelope (handleSessionUpdate) and
// the x.ai channel (x.ai/session_notification / x.ai/session/update,
// handleXaiNotification) — so every kind behaves identically regardless of
// which rail it rides.
//
//   - tag: sessionId 归属约定（官方载体恒打 sessionId；x.ai 载体空则省略，
//     withSid 约定）。
//
// Typed kind 事件（{type: <kind>, update, sessionId, meta?}）在
// params._meta 非空时携带 `meta`（官方与 x.ai 载体统一，两个载体都可能有
// _meta——eventId 等）；仅非空才带（absent key ≠ off）。
func (b *Bridge) dispatchSessionUpdateKind(sid string, params map[string]any, tag func(Event) Event) bool {
	update, _ := params[kUpdate].(map[string]any)
	if update == nil {
		return false
	}
	kind, _ := update[kSessionUpdate].(string)
	replay := paramsIsReplay(params)
	if kind == "turn_completed" {
		id := updatePromptID(update, params)
		if id != "" && fieldText(update, "prompt_id", "promptId") == "" {
			update = maps.Clone(update)
			update["prompt_id"] = id
		}
		if !replay && id != "" {
			b.mu.Lock()
			running := b.runningPromptIDLocked(sid)
			b.mu.Unlock()
			if running != "" && running != id {
				// A delayed completion must not retire the new turn's requests,
				// clear its open tools or mark the session idle.
				completed := session.TurnCompletedEventPayload{
					PromptID:   id,
					PromptText: b.resolveTurnPrompt(sid, id),
					Update:     update,
					Meta:       params[kMeta],
				}
				b.Broadcast(tag(completed.Event()))
				return true
			}
		}
	}
	if kind == "subagent_spawned" || kind == "subagent_finished" {
		update = b.subagentTargetUpdate(sid, kind, update, !replay && sessionIdExplicit(params) == sid)
	}
	// Manual compaction has no prompt or turn_completed. Consume both ACP
	// carriers before they can arm the observed-turn busy flag.
	if (strings.HasPrefix(kind, "auto_compact_") || kind == "usage_update") && !replay && b.captureCompact(sid, kind, update) {
		return true
	}
	// 回合观察（Busy 的观察腿）：两个载体（官方 session/update 与
	// x.ai/session_notification）都经过这里，是唯一收口点。
	if !replay {
		if kind == "interaction_resolved" {
			b.retireInteraction(sessionIdExplicit(params), interactionToolID(update))
		}
		if kind == "plugins_changed" || kind == "plugin_updates_installed" {
			b.mu.Lock()
			if sessionIdExplicit(params) == "" {
				clear(b.commandUpdates)
			} else {
				delete(b.commandUpdates, sid)
			}
			b.mu.Unlock()
		}
		b.observeUpdateKind(sid, kind, update)
	}
	// meta 保全：params._meta 非空时随 typed kind 事件携带。
	var kindMeta any
	if m, ok := params[kMeta].(map[string]any); ok && len(m) > 0 {
		kindMeta = m
	}
	// image 事件不经 tag 闭包（imageEvent 自带 sessionId），重放标记只能在
	// 这里单独补上。整个 dispatch 的广播点都过 tag，所以在这一处包一层即
	// 覆盖两条载体（官方 session/update 与 x.ai/session/update）——漏掉任一
	// 条都会让 session/load 的重放只有一半不上总线，进而把同一批历史里的
	// 图片与文字事件劈成两半。
	if replay {
		inner := tag
		tag = func(ev Event) Event {
			ev[kReplayInternal] = true
			return inner(ev)
		}
	}
	if !replay && kind != "user_message_chunk" {
		b.closeChunkPrompt(sid)
	}
	switch kind {
	case "agent_message_chunk":
		if text := contentText(update[kContent]); text != "" {
			ev := attachStreamMeta(session.ChunkEvent(text), params)
			if mid, ok := update["messageId"]; ok {
				ev["messageId"] = mid
			}
			// Mirror user_message_chunk: forward the chunk + content-block
			// meta (wire shape: update._meta = ContentChunk.meta →
			// hideFromScrollback; update.content._meta = TextContent.meta →
			// displayText / displayAsCron) so live rendering classifies
			// system-injected prompts exactly like the replay path does.
			if meta, ok := update[kMeta].(map[string]any); ok {
				if v, ok := meta["hideFromScrollback"]; ok {
					ev["hideFromScrollback"] = v
				}
			}
			if content, ok := update[kContent].(map[string]any); ok {
				if meta, ok := content[kMeta].(map[string]any); ok {
					for _, k := range []string{"displayText", "displayAsCron"} {
						if v, ok := meta[k]; ok {
							ev[k] = v
						}
					}
				}
			}
			// 不携带 fullUpdate（整份 update）：typed 字段即 wire 契约，
			// 两条出口（SSE / hub）本就剥离该键，且 FE 无消费者。
			b.Broadcast(tag(ev))
			// 生成输出速率（按流式字符估算，见 genrate.go）：与 chunk 同轨
			// 广播，节流后每个 session 每 ≥250ms 至多一条 active。时间源
			// 优先 _meta.agentTimestampMs + streamStartMs（agent 累计口径：
			// 速率 = 流起点之后的全部字符 / 墙钟，含首包）。
			now, streamStartMs, agentClock := metaAgentTs(params)
			if rate, ok := b.genRate.observe(sid, text, now, agentClock, streamStartMs); ok {
				b.Broadcast(tag(Event{kType: "gen_rate", kRate: rate, kActive: true}))
			}
		}
		// Image blocks ride the same chunk carrier: emit one typed image
		// event per block (text parts still go through the chunk event).
		for _, img := range contentImages(update[kContent]) {
			b.broadcastImage(sid, img, replay)
		}
		return true
	case "user_message_chunk":
		id := updatePromptID(update, params)
		if !replay && id != "" {
			b.mu.Lock()
			if s := b.sessions[sid]; s != nil && s.activePromptID == "" {
				s.activePromptID = id
			}
			b.mu.Unlock()
		}
		// 用户输入打断生成段：静默复位速率估算器（不发任何事件，
		// 客户端显示值在下一段 live 更新前保留）。
		b.genRate.reset(sid)
		var hideFromScrollback, hostTurn bool
		if meta, ok := update[kMeta].(map[string]any); ok {
			hideFromScrollback, _ = meta["hideFromScrollback"].(bool)
			hostTurn, _ = meta["hostTurn"].(bool)
		}
		var displayText string
		if content, ok := update[kContent].(map[string]any); ok {
			if meta, ok := content[kMeta].(map[string]any); ok {
				displayText, _ = meta["displayText"].(string)
			}
		}
		text := contentText(update[kContent])
		images := contentImages(update[kContent])
		if !replay && !hideFromScrollback && !hostTurn {
			promptChunkText := text
			if strings.TrimSpace(displayText) != "" {
				promptChunkText = displayText
			}
			b.recordChunkPrompt(sid, id, promptChunkText, len(images) > 0)
		}
		if text != "" {
			ev := attachStreamMeta(Event{kType: "user_chunk", kText: text}, params)
			if id != "" {
				ev["promptId"] = id
				ev[kMetaOut] = map[string]any{"promptId": id}
			}
			// Forward the chunk + content-block meta (wire shape:
			// update._meta = ContentChunk.meta → hideFromScrollback;
			// update.content._meta = TextContent.meta → displayText /
			// displayAsCron) so live rendering classifies system-injected
			// prompts exactly like the replay path does.
			if meta, ok := update[kMeta].(map[string]any); ok {
				if v, ok := meta["hideFromScrollback"]; ok {
					ev["hideFromScrollback"] = v
				}
			}
			if content, ok := update[kContent].(map[string]any); ok {
				if meta, ok := content[kMeta].(map[string]any); ok {
					for _, k := range []string{"displayText", "displayAsCron"} {
						if v, ok := meta[k]; ok {
							ev[k] = v
						}
					}
				}
			}
			// 同 agent_message_chunk：不携带 fullUpdate（typed 字段即 wire 契约）。
			b.Broadcast(tag(ev))
		}
		for _, img := range images {
			b.broadcastImage(sid, img, replay)
		}
		return true
	case "agent_thought_chunk":
		text := contentText(update[kContent])
		ev := attachStreamMeta(session.ThoughtEvent(text), params)
		if meta, ok := update[kMeta].(map[string]any); ok {
			ev[kMetaOut] = meta
		}
		if text == "" {
			// A separate item completion updates its existing row without
			// adding a token to the generation rate.
			id, _ := ev["thoughtId"].(string)
			start := toInt64(ev["thoughtStartMs"])
			if id != "" && start > 0 && toInt64(ev["thoughtEndMs"]) > start {
				b.Broadcast(tag(ev))
			}
			return true
		}
		b.Broadcast(tag(ev))
		now, streamStartMs, agentClock := metaAgentTs(params)
		if rate, ok := b.genRate.observe(sid, text, now, agentClock, streamStartMs); ok {
			b.Broadcast(tag(Event{kType: "gen_rate", kRate: rate, kActive: true}))
		}
		return true
	case "tool_call":
		// 工具执行打断生成段：复位段状态（新段从首包重新计时）并广播
		// active:false（不带 rate）——前端收到后清除速率显示（只在输
		// 出过程中显示）。
		b.genRate.reset(sid)
		b.liveToolResolve(sid, "tool_call", update, params, replay)
		b.Broadcast(tag(Event{kType: "gen_rate", kActive: false}))
		b.Broadcast(tag(session.ToolCallEvent(update)))
		return true
	case "tool_call_update":
		b.liveToolResolve(sid, "tool_call_update", update, params, replay)
		if !replay {
			compactToolUpdate(update)
		}
		b.Broadcast(tag(session.ToolCallUpdateEvent(update)))
		return true
	case "plan":
		b.Broadcast(tag(Event{kType: "plan", kEntries: update[kEntries]}))
		return true
	case "usage_update":
		b.trackUsage(sid, toInt64(update[kUsed]), toInt64(update[kSize]))
		ev := session.UsageEvent(nil)
		ev[kUsed], ev[kSize], ev[kCost] = update[kUsed], update[kSize], update[kCost]
		b.Broadcast(tag(ev))
		return true
	case "current_mode_update":
		// ACP CurrentModeUpdate is {currentModeId} (enter_plan_mode /
		// exit_plan_mode and session/set_mode). Looking only for modeState
		// left s.modes stale, so the FE composer never followed the agent.
		b.mu.Lock()
		modes := b.applyCurrentModeUpdateLocked(sid, update)
		b.mu.Unlock()
		b.Broadcast(tag(Event{kType: "modes_update", "modes": modes}))
		return true
	case "config_option_update":
		b.mu.Lock()
		if co := pick([]map[string]any{update}, kConfigOptions, "options"); co != nil {
			if s := b.sessions[sid]; s != nil {
				s.configOpts = co
			}
		}
		var co any
		if s := b.sessions[sid]; s != nil {
			co = s.configOpts
		}
		b.mu.Unlock()
		b.Broadcast(tag(Event{kType: "config_options_update", kConfigOptions: co}))
		return true
	case "available_commands_update":
		// ACP AvailableCommandsUpdate is {availableCommands}, not {commands}.
		cmds, ok := pick([]map[string]any{update}, kAvailableCommands, "available_commands", kCommands).([]any)
		if ok && !replay && sessionIdExplicit(params) != "" {
			b.Broadcast(tag(Event{kType: "commands_update", kCommands: b.recordCommands(sid, cmds)}))
		}
		return true
	case "session_info_update", "session_info":
		// session_info_update 是官方 ACP SessionUpdate 的 kind（serde tag
		// "sessionUpdate"，agent-client-protocol-schema client.rs:106）；
		// 旧版 x.ai 载体曾用裸 "session_info" 形式——两者等价合并。
		// title/updatedAt roster 跟踪两个载体都要有。
		b.mu.Lock()
		if s := b.sessions[sid]; s != nil {
			if t, ok := update[kTitle].(string); ok && t != "" {
				s.Title = t
			}
			if u, ok := update[kUpdatedAt].(string); ok && u != "" {
				s.UpdatedAt = u
			}
		}
		b.mu.Unlock()
		ev := Event{
			kType:      "session_info",
			kTitle:     update[kTitle],
			kUpdatedAt: update[kUpdatedAt],
		}
		if v, ok := titleIsManualFrom(params, update); ok {
			ev["titleIsManual"] = v
		}
		b.Broadcast(tag(ev))
		return true
	case "scheduled_task_created":
		// 复用 x.ai 通道的归一化 helper（task/rawTask/rawParams/meta 保全，
		// 见 broadcastScheduledTaskCreated）。
		b.broadcastScheduledTaskCreated(sid, params, tag)
		return true
	case "scheduled_task_deleted":
		b.broadcastScheduledTaskDeleted(sid, params, tag)
		return true
	case "background_tasks":
		// SessionUpdate::BackgroundTasks 原生全量快照：
		// 权威替换原 updates.jsonl 扫描与 lsof 探测。
		var rawTasks []any
		if t, ok := update["tasks"].([]any); ok {
			rawTasks = t
		}
		snapshot := taskProbeSnapshot(rawTasks)
		b.mu.Lock()
		if s := b.sessions[sid]; s != nil {
			if !replay && (len(s.liveTasks) > 0 || hasRunningTask(snapshot) || hasRunningTask(s.backgroundTasks)) {
				b.idleSince = time.Now()
			}
			s.backgroundTasks = snapshot
			if update["truncated"] == true {
				s.backgroundTasks = nil
			} else if !replay && snapshot != nil {
				s.liveTasks = nil
			}
		}
		b.mu.Unlock()
		ev := Event{
			kType:       "background_tasks",
			"tasks":     rawTasks,
			"truncated": update["truncated"],
		}
		if kindMeta != nil {
			ev[kMetaOut] = kindMeta
		}
		b.Broadcast(tag(ev))
		return true
	case "task_backgrounded", "task_completed", "monitor_event":
		if !replay && kind != taskEventMonitor {
			b.observeTask(sid, kind, update)
		}
		// 形状与其它 kind typed 事件统一：{type, update, sessionId}
		// （update = 原始 update 对象）。x.ai standalone 通知通道
		// （x.ai/task_backgrounded / x.ai/task_completed /
		// x.ai/monitor_event 方法）保持 {type, params, sessionId} 不动
		// —— 不同载体，形状跟随 wire（见 handleXaiNotification）。
		ev := Event{kType: kind, kUpdate: update}
		if kindMeta != nil {
			ev[kMetaOut] = kindMeta
		}
		b.Broadcast(tag(ev))
		return true
	case "model_auto_switched", "model_changed":
		// 先发原样 typed 事件再改缓存：FE 的提示行（notifMemory.ts /
		// notifApps.ts）靠「上一个名称 ≠ 新名称」判断要不要落一行，而
		// models_update / model 会先把 modelName 写成新值——顺序反过来，
		// prevName 已等于新名称，提示行永远不会出现。
		//  - model_auto_switched：两个其它事件只换 caption / 目录，不带
		//    previous_model_id / reason，web 端无法据此说明「原模型已下线」。
		//    new_model_id 为空（同族也无兜底、prompt 被拦）时同样要发——
		//    那种情况下 handleModelSwitchKind 提前返回，只能靠 reason 告知
		//    用户。
		//  - model_changed：别的客户端切模型时这一端没有「模型已从 X 切换
		//    到 Y」滚动行；自己的切换有 setModel 的乐观回声行，回合内
		//    prevName 已等于新名称，同名守卫会去重。
		ev := Event{kType: kind, kUpdate: update}
		if kindMeta != nil {
			ev[kMetaOut] = kindMeta
		}
		b.Broadcast(tag(ev))
		// roster models 缓存更新 + models_update / model 广播（typed 语义
		// 事件，见 handleModelSwitchKind）；kind modeled → 无 generic，
		// FE 改用 typed 消费。
		b.handleModelSwitchKind(sid, update, tag)
		return true
	case "pending_interaction", "interaction_resolved", "relay_sync_status",
		"memory_flush_started", "memory_flush_completed",
		"memory_dream_completed", "memory_session_saved":
		// Host-internal or background housekeeping updates already processed above
		// (retireInteraction / observeUpdateKind); no browser UI consumes them.
		return true
	case "turn_completed", "response_completed":
		// Both boundaries end a generation segment; only turn_completed
		// ends the tool loop and the frontend turn.
		b.genRate.reset(sid)
		b.Broadcast(tag(Event{kType: "gen_rate", kActive: false}))
		if kind == "response_completed" {
			return true
		}
		b.liveToolResolve(sid, "turn_completed", nil, params, replay)
		// typed 事件是 FE 回合封口语义（update 原样含 stop_reason /
		// prompt_id / usage 等字段）；usage 提取保留在两个载体
		// （handleSessionUpdate / handleXaiNotification）。
		pid := updatePromptID(update, params)
		completed := session.TurnCompletedEventPayload{
			PromptID:   pid,
			PromptText: b.resolveTurnPrompt(sid, pid),
			Update:     update,
			Meta:       kindMeta,
		}
		b.Broadcast(tag(completed.Event()))
		return true
	default:
		// Only explicitly registered SessionUpdates may become typed events.
		// Unknown kinds and names shared with control events stay generic.
		if !events.Trait(kind).ForwardUpdate {
			return false
		}
		ev := Event{kType: kind, kUpdate: update}
		if kindMeta != nil {
			ev[kMetaOut] = kindMeta
		}
		b.Broadcast(tag(ev))
		return true
	}
}

func (b *Bridge) liveToolLocked(sid string) *liveToolResolver {
	if b.liveTools == nil {
		b.liveTools = make(map[string]*liveToolResolver)
	}
	r := b.liveTools[sid]
	if r == nil {
		r = &liveToolResolver{}
		b.liveTools[sid] = r
	}
	return r
}

// liveToolResolve 给实时工具事件打上与历史主路径同一套合成 ID。
// session/load 重放（isReplay）整段跳过：HTTP 历史已经按 synth:call:<ts>:<k>
// 注入过，重放再跑会把 live 计数器/open 集冲掉，后续真 live 对不上。
func (b *Bridge) liveToolResolve(sid, su string, update, params map[string]any, replay bool) {
	if replay {
		return
	}
	ts, eventID := paramsSynthMeta(params)

	b.mu.Lock()
	r := b.liveToolLocked(sid)
	if r.seeded {
		r.handleLive(su, update, ts, eventID)
		b.mu.Unlock()
		return
	}
	cwd := ""
	if s := b.sessions[sid]; s != nil {
		cwd = s.Cwd
	}
	b.mu.Unlock()

	var view *normalizedHistory
	if cwd != "" && sid != "" {
		if path := sessionUpdatesFile(b.grokHome(), cwd, sid); path != "" {
			view, _ = b.normalizedSessionHistory(path)
		}
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	r = b.liveToolLocked(sid)
	if !r.seeded {
		r.seedFrom(view)
	}
	r.handleLive(su, update, ts, eventID)
}

// unwrapExtMethod normalizes the two x.ai wire forms:
//   - direct:  {"method":"x.ai/foo", "params":{...}}          -> x.ai/foo
//   - wrapped: {"method":"_x.ai/foo","params":{"method":"x.ai/foo","params":{...}}} -> x.ai/foo
//
// For the wrapped leader form, an explicit sessionId carried on the OUTER
// envelope params (leader routing meta) is preserved into the inner params
// when the inner ones lack both id keys — so sessionIdFrom prefers the
// explicit id instead of falling back to the host's active session.
func unwrapExtMethod(method string, params map[string]any) (string, map[string]any) {
	if !strings.HasPrefix(method, "_x.ai/") {
		return method, params
	}
	if inner, ok := params[kMethod].(string); ok && strings.HasPrefix(inner, "x.ai/") {
		if innerParams, ok := params[kParams].(map[string]any); ok {
			_, hasCamel := innerParams[kSessionID]
			_, hasSnake := innerParams[kSessionIDS]
			if !hasCamel && !hasSnake {
				if sid, ok := params[kSessionID].(string); ok && sid != "" {
					innerParams[kSessionID] = sid
				} else if sid, ok := params[kSessionIDS].(string); ok && sid != "" {
					innerParams[kSessionIDS] = sid
				}
			}
			return inner, innerParams
		}
		return inner, map[string]any{}
	}
	return strings.TrimPrefix(method, "_"), params
}

// handleXaiNotification forwards x.ai/* extension notifications to browsers
// as typed SSE events. Unknown methods fall back to a generic
// ext_notification event so nothing is silently dropped.
func (b *Bridge) handleXaiNotification(method string, params map[string]any) {
	// Tag every extension notification with its originating session so the
	// dashboard can bucket multi-session activity. session/load 的重放走
	// dispatchSessionUpdateKind 的 tag 包装拦（两条载体共用）；这里的 generic
	// 兜底广播不过 dispatch，必须自己盖章，否则未建模 kind 的重放仍会上总线。
	sid := b.sessionIdFrom(params)
	replay := paramsIsReplay(params)
	withSid := func(ev Event) Event {
		if sid != "" {
			ev[kSessionID] = sid
		}
		if replay {
			ev[kReplayInternal] = true
		}
		return ev
	}
	switch method {
	case "x.ai/session_notification", "x.ai/session/update":
		// Kind 分发（含 session_info 的 title/updatedAt roster 跟踪）在
		// dispatchSessionUpdateKind —— 与官方 session/update 载体一致。
		// modeled kind 只发 typed；仅当 dispatch 返回 false（未建模）时
		// generic 照发，携带完整 params 使 `_meta`（eventId 等）保全
		// 方式保持现状。
		if !b.dispatchSessionUpdateKind(sid, params, withSid) {
			b.Broadcast(withSid(Event{kType: "session_notification", kMethod: method, kParams: params}))
		}
		// grok ships usage inside response_completed / turn_completed
		// notifications instead of the standard usage_update carrier —
		// surface the context-window `used` (_meta.totalTokens, the TUI
		// ⇣ counter source) as a normal usage event. x.ai notifications
		// usually don't carry it (keep the last known usage on turn end,
		// same as the TUI). 实测 FE 只 merge used/size，usage 账本对象
		// 是死字段——不再透传。typed 事件（dispatch 已发）是 FE 回合
		// 封口语义；usage 提取保留在此（x.ai 载体不带 size:nil，官方
		// 载体带 —— 保持原状，不统一）。
		if up, ok := params[kUpdate].(map[string]any); ok {
			if kind, _ := up[kSessionUpdate].(string); kind == "response_completed" || kind == "turn_completed" {
				ev := session.UsageEvent(nil)
				if meta, ok := params[kMeta].(map[string]any); ok {
					if used, ok := asInt(meta["totalTokens"]); ok && used > 0 {
						ev[kUsed] = used
						b.trackUsage(sid, used, 0)
					}
				}
				// Only broadcast when there is something to update —
				// an empty usage event (no _meta.totalTokens) would
				// otherwise null the client's `used`.
				if len(ev) > 1 {
					b.Broadcast(withSid(ev))
				}
			}
		}
	case "x.ai/task_backgrounded", "x.ai/task_completed":
		kind := strings.TrimPrefix(method, "x.ai/")
		if !replay {
			b.observeTask(sid, kind, params)
		}
		b.Broadcast(withSid(Event{kType: kind, kUpdate: withSessionUpdateTag(params, kind)}))
	case "x.ai/monitor_event":
		b.Broadcast(withSid(Event{kType: "monitor_event", kUpdate: withSessionUpdateTag(params, "monitor_event")}))
	case "x.ai/git_head_changed":
		// Stash the head into the roster so /api/session-info can serve it.
		b.mu.Lock()
		if s := b.sessions[sid]; s != nil {
			if v, ok := params["branch"].(string); ok {
				s.gitBranch = v
			}
			if v, ok := params["isWorktree"].(bool); ok {
				s.gitWorktree = v
			}
			if v, ok := params["mainRepo"].(string); ok {
				s.gitMainRepo = v
			}
		}
		b.mu.Unlock()
		b.Broadcast(withSid(Event{kType: "git_head_changed", kParams: params}))
	case "x.ai/yolo_mode_changed":
		// Permission-mode change: CLIENT-SCOPED on the agent side (applies
		// to every resident session of the sending client), so the broadcast
		// deliberately carries NO sessionId — withSid's active-session
		// fallback would mis-tag it in multi-session setups and mislead
		// frontends into treating a global toggle as session-scoped.
		// Also mirror the agent's (echoed) mode into the host record so
		// later hello snapshots carry the agent's real state.
		b.recordPermissionMode(permissionModeFromParams(params))
		b.Broadcast(Event{kType: "yolo_mode_changed", kParams: params})
	case "x.ai/mcp/server_status":
		b.Broadcast(withSid(Event{kType: "mcp_server_status", kParams: params}))
	case "x.ai/mcp/tools_changed", "x.ai/mcp_initialized":
		b.Broadcast(withSid(Event{kType: "mcp_tools_changed", kParams: params}))
	case "x.ai/mcp/servers_updated":
		b.Broadcast(withSid(Event{kType: "mcp_servers_updated", kParams: params}))
	case "x.ai/sessions/changed":
		b.Broadcast(Event{kType: "sessions_changed", kParams: params})
	case "x.ai/models/update":
		// Each session retains its own selection. No mutable rows cross sessions.
		b.mu.Lock()

		for id, act := range b.sessions {
			b.applyModelsCatalog(act, cloneAny(params).(map[string]any))
			b.Broadcast(Event{kType: "models_update", kSessionID: id, kParams: cloneAny(act.models), "raw": params})
		}
		b.mu.Unlock()
	case "x.ai/announcements/update":
		b.Broadcast(Event{kType: "announcements_update", kParams: params})
	case "x.ai/scheduled_task_fired":
		b.Broadcast(withSid(Event{kType: "scheduled_task_fired", kUpdate: withSessionUpdateTag(params, "scheduled_task_fired")}))
	case "x.ai/scheduled_task_created":
		// 归一化逻辑抽到 broadcastScheduledTaskCreated（与 sessionUpdate
		// kind 分发共享）：task/rawTask/rawParams/meta 保全，见该 helper。
		b.broadcastScheduledTaskCreated(sid, params, withSid)
	case "x.ai/scheduled_task_deleted":
		b.broadcastScheduledTaskDeleted(sid, params, withSid)
	case "x.ai/session/prompt_complete":
		pid := updatePromptID(params, nil)
		if !replay && sid != "" && pid != "" {
			b.mu.Lock()
			b.clearRunningPromptLocked(sid, pid)
			b.mu.Unlock()
		}
		update := map[string]any{kSessionUpdate: "turn_completed"}
		if pid != "" {
			update["prompt_id"] = pid
		}
		if sr, _ := pick([]map[string]any{params}, "stopReason", "stop_reason").(string); sr != "" {
			update["stop_reason"] = sr
		}
		if ar, _ := pick([]map[string]any{params}, "agentResult", "agent_result").(string); ar != "" {
			update["agent_result"] = ar
		}
		completed := session.TurnCompletedEventPayload{
			PromptID:   pid,
			PromptText: b.resolveTurnPrompt(sid, pid),
			Update:     update,
		}
		if len(params) > 0 {
			completed.Meta = params
		}
		b.Broadcast(withSid(completed.Event()))
	case "x.ai/mcp/elicit_complete":
		id := fieldText(params, "elicitationId")
		if id == "" {
			return
		}
		ev := Event{kType: "mcp_elicit_complete", "elicitationId": id}
		if server := fieldText(params, "serverName"); server != "" {
			ev["serverName"] = server
		}
		b.Broadcast(withSid(ev))
	case "x.ai/queue/changed":
		// prompt 队列变更（session/prompt_queue.rs QUEUE_CHANGED_METHOD）。
		// 队列状态不落盘、load 不回放 —— 缓存最近一次快照，供
		// /api/queue/status 在 FE load 会话后主动拉取对齐镜像
		// （断线期间错过的广播靠它补上）。cloneAny 隔离副本，快照
		// 与后续 broadcast 序列化互不共享存储。
		if replay {
			return
		}
		if sid != "" {
			b.mu.Lock()
			if b.queueSnapshots == nil {
				b.queueSnapshots = map[string]map[string]any{}
			}
			if snap, ok := cloneAny(params).(map[string]any); ok {
				b.queueRevision++
				snap["queueRevision"] = b.queueRevision
				params = cloneAny(snap).(map[string]any)
				if queueHoldsWork(snap) || queueHoldsWork(b.queueSnapshots[sid]) {
					b.idleSince = time.Now()
				}
				b.queueSnapshots[sid] = snap
				for id, version := range b.queueEdits[sid] {
					if v, found := nativeQueueVersion(snap, id); !found || v != version {
						delete(b.queueEdits[sid], id)
					}
				}
			}
			b.mu.Unlock()
		}
		b.Broadcast(withSid(Event{kType: "queue_changed", kParams: params}))
	case "x.ai/config_changed", "x.ai/settings/update",
		"x.ai/fs_notify", "x.ai/fs/index", "x.ai/fs/index/delta",
		"x.ai/search/content/status", "x.ai/search/fuzzy/status",
		"x.ai/git/worktree/status",
		"x.ai/leader/version_mismatch", "x.ai/leader_reconnected",
		"x.ai/scheduled_task_inject_prompt", "x.ai/session/updates/chunk",
		"x.ai/session/setup":
		// Panel-local, driver-only, or setup-progress notifications with no browser consumer;
		// drop here so they never consume SSE/WS bandwidth or fall into ext_notification.
		return
	case "x.ai/mcp/init_progress":
		// MCP 初始化进度（extensions/mcp.rs INIT_PROGRESS）。
		b.Broadcast(withSid(Event{kType: "mcp_init_progress", kParams: params}))
	case "x.ai/terminal/pty/notification":
		// The PTY rail has no sessionId. Only route terminal-scoped frames into
		// the host terminal stream; drop unscoped PTY notifications.
		if fieldText(params, "terminalId") != "" {
			b.terminalNotification(params)
		}
		return
	case "x.ai/session/interjection":
		// 回合中插话（session/acp_session_impl/interjection.rs:171）：
		// {sessionId, text, interjectionId?}。
		b.Broadcast(withSid(Event{kType: "session_interjection", kParams: params}))
	case "x.ai/follow_ups":
		// 回合结束后的建议 chips（TUI app/acp_handler/follow_ups.rs 渲染；
		// params 含 response_id / follow_ups 列表，原样透传）。
		b.Broadcast(withSid(Event{kType: "follow_ups", kParams: params}))
	default:
		b.Broadcast(withSid(Event{kType: "ext_notification", kMethod: method, kParams: params}))
	}
}
