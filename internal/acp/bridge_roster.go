package acp

import (
	"fmt"
	"log"
	"os/exec"
	"sort"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-hub/wire/session"
)

// broadcastRosterChange pushes sessions_changed so clients refresh the
// dashboard list whenever the roster or a session's live state changed.
//
// No payload: the roster membership or a row's non-live fields changed
// (create / delete / load / rename / rewind), which clients can only learn
// by re-reading the list.
func (b *Bridge) broadcastRosterChange() {
	b.Broadcast(Event{kType: "sessions_changed", kParams: map[string]any{}})
}

// rosterRow builds the `sessions[]` entry for one session — the same shape
// /api/sessions produces for live rows, minus the [bg] census fields (those
// come from the on-disk scan and are unaffected by a busy flip).
//
// Callers must NOT hold b.mu.
func (b *Bridge) rosterRow(sid string) map[string]any {
	b.mu.Lock()
	s := b.sessions[sid]
	if s == nil {
		b.mu.Unlock()
		return nil
	}
	row := map[string]any{
		kSessionID: sid,
		"status": map[string]any{
			"state":         s.State(),
			"busy":          s.Busy,
			"awaitingInput": s.AwaitingInput,
			"lastActiveAt":  s.LastActiveAt,
		},
	}
	if s.Cwd != "" {
		row["cwd"] = s.Cwd
	}
	if s.Title != "" {
		row[kTitle] = s.Title
	}
	if s.UpdatedAt != "" {
		row[kUpdatedAt] = s.UpdatedAt
	}
	b.mu.Unlock()
	return row
}

// broadcastRosterRows pushes sessions_changed carrying the affected rows, so
// clients patch their list instead of re-fetching it. Used for live-state
// transitions only (busy / awaiting flips): those are the high-frequency
// ones — a turn boundary fires two of them — and the list read behind them
// costs a full census scan.
//
// Rows omit the [bg] census fields by design; a client merging in place must
// keep the values it already has (absent ≠ zero).
func (b *Bridge) broadcastRosterRows(sids ...string) {
	upserted := make([]any, 0, len(sids))
	for _, sid := range sids {
		if row := b.rosterRow(sid); row != nil {
			upserted = append(upserted, row)
		}
	}
	if len(upserted) == 0 {
		return
	}
	b.Broadcast(Event{kType: "sessions_changed", kParams: map[string]any{"upserted": upserted}})
}

// sessionIdExplicit returns the sessionId explicitly carried by
// notification params — camelCase "sessionId" (the standard carrier key)
// or snake_case "session_id" (some x.ai rails) — and "" when absent. NO
// active-session fallback: the official session/update carrier always
// carries the id, so handleSessionUpdate uses this directly — falling back
// to the host's active session there would mis-tag events in multi-client
// setups.
func sessionIdExplicit(params map[string]any) string {
	if sid, ok := params[kSessionID].(string); ok && sid != "" {
		return sid
	}
	if sid, ok := params[kSessionIDS].(string); ok && sid != "" {
		return sid
	}
	return ""
}

// sessionIdFrom returns the sessionId carried by an agent notification
// envelope: the explicit params id wins (sessionIdExplicit); otherwise the
// active session is the defensive fallback. Only rails that genuinely
// never carry an explicit id (machine-wide broadcasts such as
// x.ai/announcements/update / x.ai/models/update / x.ai/leader_reconnected)
// hit the fallback — for those the active-session tag is the host's best
// guess. Session-scoped carriers always carry the id and never fall back.
func (b *Bridge) sessionIdFrom(params map[string]any) string {
	if sid := sessionIdExplicit(params); sid != "" {
		return sid
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if act := b.activeSessionLocked(); act != nil {
		return act.SessionID
	}
	return ""
}

// cloneAny deep-copies JSON-like structures (maps/slices) so snapshots
// handed out for lock-free serialization never share storage with live
// bridge state (a concurrent in-place map write during json.Marshal is a
// fatal race — "concurrent map read and map write").
func cloneAny(v any) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, val := range t {
			out[k] = cloneAny(val)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, val := range t {
			out[i] = cloneAny(val)
		}
		return out
	case map[string]string:
		out := make(map[string]string, len(t))
		for k, val := range t {
			out[k] = val
		}
		return out
	default:
		return v
	}
}

// Normalize native preferences here so shared status consumers only see
// the driver-independent version and display flag.
func agentDisplay(info, auth map[string]any) *session.AgentDisplay {
	meta, _ := info["_meta"].(map[string]any)
	version, _ := meta["agentVersion"].(string)
	show, ok := auth["show_resolved_model"].(bool)
	if !ok {
		show, ok = auth["showResolvedModel"].(bool)
	}
	if version == "" && !ok {
		return nil
	}
	display := &session.AgentDisplay{Version: version}
	if ok {
		display.ShowResolvedModel = &show
	}
	return display
}

// The session selection wins, including an explicitly empty catalog. Only the
// model fields of the process-wide initialize response can fill a missing one.
func initialModels(info map[string]any) any {
	meta, _ := info[kMeta].(map[string]any)
	for _, candidate := range []any{meta["modelState"], info["modelState"], info["models"], info} {
		m, _ := candidate.(map[string]any)
		current := modelText(m, "currentModelId", "current_model_id", "current", "modelId", "modelName", "model")
		rows, ok := m["availableModels"].([]any)
		if !ok {
			rows, ok = m["available_models"].([]any)
		}
		if current == "" && !ok {
			continue
		}
		out := map[string]any{}
		if current != "" {
			out["currentModelId"] = current
		}
		if ok {
			out["availableModels"] = cloneAny(rows)
		}
		if effort := modelText(m, "reasoningEffort", "reasoning_effort", "currentReasoningEffort"); effort != "" {
			out["reasoningEffort"] = effort
		}
		return out
	}
	return nil
}

func canonicalGrokPermission(raw string) string {
	switch raw {
	case "auto":
		return "auto"
	case "always-approve":
		return "always-approve"
	default:
		return "normal"
	}
}

func grokModeOptions() []session.ModeOption {
	return []session.ModeOption{
		{Value: "normal", Name: "Normal", Description: "标准模式，敏感操作按需审批", DuringTurn: true},
		{Value: "auto", Name: "帮我审批", Description: "自动模式，自动执行常用安全工具", DuringTurn: true},
		{Value: "always-approve", Name: "Always-Approve", Description: "始终允许，完全自主执行所有操作", Unrestricted: true, DuringTurn: true},
	}
}

// Called under b.mu. Permission can be shared, but Plan always belongs to
// the individual actor. A sleeping actor must confirm its state on attach.
func (b *Bridge) sessionModeLocked(s *SessionState) *session.ModePatch {
	if s == nil || s.unloaded {
		return nil
	}
	perm := s.permissionMode
	if perm == "" {
		perm = b.permMode
	}
	modes, _ := s.modes.(map[string]any)
	plan := currentModeIDOf(modes) == "plan"
	return &session.ModePatch{Permission: canonicalGrokPermission(perm), Plan: &plan}
}

func (b *Bridge) RuntimeModesSnapshot(sessionID string) session.RuntimeModes {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := session.RuntimeModes{Permission: canonicalGrokPermission(b.permMode), Options: grokModeOptions()}
	if mode := b.sessionModeLocked(b.sessions[sessionID]); mode != nil {
		out.Permission, out.Plan, out.PlanDuringTurn = mode.Permission, mode.Plan, true
	}
	return out
}

// Permission and Plan are independent. Add the known permission flags to a
// copy, preserving native mode IDs and any explicit agent permission fields.
func (s *SessionState) modesSnapshot() any {
	modes := cloneAny(s.modes)
	if s.unloaded {
		return modes
	}
	if modes == nil && s.permissionMode == "" {
		return nil
	}
	if modes == nil {
		modes = map[string]any{}
	}
	m, ok := modes.(map[string]any)
	if !ok {
		return modes
	}
	m["plan"] = currentModeIDOf(m) == "plan"
	if s.permissionMode != "" {
		m["permission"] = canonicalGrokPermission(s.permissionMode)
		hasPermFlag := false
		for _, key := range []string{"permissionMode", "permission_mode", "yoloMode", "yolo_mode", "autoMode", "auto_mode"} {
			if _, present := m[key]; present {
				hasPermFlag = true
				break
			}
		}
		if !hasPermFlag {
			m["yoloMode"] = s.permissionMode == "always-approve"
			m["autoMode"] = s.permissionMode == "auto"
		}
	}
	return m
}

// Copy the mutable session state before releasing b.mu. All activation paths
// and the HTTP snapshot use this same view, including a boot with no session.
func (b *Bridge) readySnapshotLocked(row *SessionState) session.ReadySnapshot {
	out := session.ReadySnapshot{HostID: b.hostID, HostName: b.hostName, AgentDisplay: agentDisplay(b.agentInfo, b.authMeta)}
	if row != nil {
		out.SessionID, out.Cwd = row.SessionID, row.Cwd
		out.Models = cloneAny(row.models)
		out.Modes = row.modesSnapshot()
		out.ConfigOptions = cloneAny(row.configOpts)
	}
	if out.Models == nil {
		out.Models = initialModels(b.agentInfo)
	}
	return out
}

func (b *Bridge) readyLocked() bool {
	return b.ready || b.bootOK || (b.standby && !b.booting && b.bootError == "")
}

// Settle stale observed turns just like Snapshot, without copying models,
// permission prompts or the sorted roster into each heartbeat.
func (b *Bridge) HostSummary() protocol.HostSummary {
	b.clientReqMu.Lock()
	defer b.clientReqMu.Unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	b.settleTurnsLocked(time.Now().UnixMilli())
	out := protocol.HostSummary{HostID: b.hostID, HostName: b.hostName, Ready: b.readyLocked(), Booting: b.booting}
	b.clientReqs.Range(func(_, _ any) bool {
		out.PendingCount++
		return true
	})
	for _, s := range b.sessions {
		if s.Busy {
			out.Busy = true
			break
		}
	}
	return out
}

func (b *Bridge) Snapshot() Status {
	b.clientReqMu.Lock()
	defer b.clientReqMu.Unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	// Read-time settle: hello / /api-status roster rows and the enriched
	// session/list must agree about which observed turns already went stale.
	// No sessions_changed here — the push rides on the ListSessions settle,
	// and every client that reads this snapshot gets the fresh value anyway.
	b.settleTurnsLocked(time.Now().UnixMilli())
	var pending []PendingReq
	b.clientReqs.Range(func(key, value any) bool {
		cr := value.(*clientRequest)
		pending = append(pending, cr.pending(key.(string)))
		return true
	})
	roster := make([]session.SessionSnapshot, 0, len(b.sessions))
	busy := false
	for _, s := range b.sessions {
		row := s.public()
		row.RuntimeMode = b.sessionModeLocked(s)
		roster = append(roster, row.Snapshot())
		if s.Busy {
			busy = true
		}
	}
	// Most recently active first — dashboard ordering.
	sort.Slice(roster, func(i, j int) bool {
		if roster[i].LastActiveAt != roster[j].LastActiveAt {
			return roster[i].LastActiveAt > roster[j].LastActiveAt
		}
		return roster[i].CreatedAt > roster[j].CreatedAt
	})
	act := b.activeSessionLocked()
	var sessionMeta any
	if act != nil {
		sessionMeta = cloneAny(act.sessionMeta)
	}
	// AuthMeta/SessionMeta 是 any 字段：有类型的 nil map 装进 any 后
	// omitempty 会失效（输出 null），所以 nil 时不装。
	var authMeta any
	if b.authMeta != nil {
		authMeta = b.authMeta
	}
	return Status{
		AuthMeta:    authMeta,
		SessionMeta: sessionMeta,
		HostSnapshot: session.HostSnapshot{
			// Ready 表示可用。首次启动前和空闲停机后均能接收请求并按需启动。
			// b.ready 只在会话建立/加载后置位，boot 完成但一台会话都没有时
			// 恒为 false——只报它会让空机在客户端一直停在「连接中/启动中」。
			Ready:           b.readyLocked(),
			Busy:            busy,
			Booting:         b.booting,
			ReadySnapshot:   b.readySnapshotLocked(act),
			HomeDir:         b.homeDir,
			BootError:       b.bootError,
			PendingRequests: pending,
			Capabilities:    DefaultClientCaps(),
			Roster:          roster,
			AgentStartedAt:  b.agentStartedAt,
			// b.mu is already held (Snapshot locks at entry) — read the field
			// directly, never via PermissionMode() (it would self-deadlock).
			PermissionMode: b.permMode,
		},
	}
}

// broadcastScheduledTaskCreated normalizes the scheduled_task_created wire
// shapes — the SessionUpdate::ScheduledTaskCreated carrier（snake_case
// task_id/prompt/human_schedule/next_fire_at，extensions/notification.rs）
// or the standalone x.ai notification（camelCase task 对象 / 顶层
// taskId）— into ONE typed event. The normalized `task` keeps the FE
// contract (taskId/prompt/interval/nextFireAt); `rawTask`/`rawParams`/
// `meta` preserve every remaining original field (humanSchedule, status,
// enabled, createdAt, lastFiredAt, timezone, _meta.eventId /
// x.ai/schedulerGeneration / x.ai/schedulerRevision, …) so nothing is
// dropped. Shared by the x.ai method channel (x.ai/scheduled_task_created)
// and the sessionUpdate kind dispatch.
func (b *Bridge) broadcastScheduledTaskCreated(sid string, params map[string]any, tag func(Event) Event) {
	task, _ := params["task"].(map[string]any)
	update, _ := params[kUpdate].(map[string]any)
	ev := Event{
		kType: "scheduled_task_created",
		"task": map[string]any{
			"taskId":     pick([]map[string]any{task, update, params}, "taskId", "task_id"),
			"prompt":     pick([]map[string]any{task, update, params}, "prompt"),
			"interval":   pick([]map[string]any{task, update, params}, "interval", "humanSchedule", "human_schedule"),
			"nextFireAt": pick([]map[string]any{task, update, params}, "nextFireAt", "next_fire_at"),
		},
	}
	// Full original payloads ride along — nothing is dropped anymore.
	ev["rawParams"] = params
	if len(update) > 0 {
		ev["rawTask"] = update
	}
	if meta, ok := params[kMeta].(map[string]any); ok {
		ev[kMetaOut] = meta
	}
	b.Broadcast(tag(ev))
}

// broadcastScheduledTaskDeleted normalizes the scheduled_task_deleted wire
// shapes (SessionUpdate::ScheduledTaskDeleted {task_id} or the standalone
// x.ai notification) into ONE typed event. rawParams preserves the full
// original params (e.g. session_id + _meta.eventId / scheduler
// generation-revision stamps). Shared by the x.ai method channel and the
// sessionUpdate kind dispatch.
func (b *Bridge) broadcastScheduledTaskDeleted(sid string, params map[string]any, tag func(Event) Event) {
	task, _ := params["task"].(map[string]any)
	update, _ := params[kUpdate].(map[string]any)
	ev := Event{
		kType:    "scheduled_task_deleted",
		"taskId": pick([]map[string]any{task, update, params}, "taskId", "task_id"),
	}
	// reason 归一化（1.0.4 起 SessionUpdate::ScheduledTaskDeleted 带
	// reason：completed/expired/deleted/shutdown）：依次从 update →
	// params → task 提取，无来源时缺省 unknown（旧宿主/旧版本数据）。
	if reason, _ := pick([]map[string]any{update, params, task}, "reason").(string); reason != "" {
		ev["reason"] = reason
	} else {
		ev["reason"] = "unknown"
	}
	// rawParams preserves the full original params (e.g. session_id +
	// _meta.eventId / scheduler generation-revision stamps).
	ev["rawParams"] = params
	if meta, ok := params[kMeta].(map[string]any); ok {
		ev[kMetaOut] = meta
	}
	b.Broadcast(tag(ev))
}

// resetRoster 清理 agent 进程死亡后的 in-memory 状态：清空 roster 与
// 队列快照缓存、保留 lastSession 指针、让所有在飞 RPC 立即失败返回。
// 只做清理，绝不杀进程 —— 2026-08-14 起 host 假设 agent 可靠，进程
// 生命周期完全交给外部，host 只在进程退出后把状态收拾干净并报错。
// 返回清理前快照的 lastSession（active 优先），供调用方打日志。
func (b *Bridge) resetRoster(reason string) (string, string) {
	return b.resetProcessRoster(reason, nil)
}

func (b *Bridge) resetProcessRoster(reason string, expected *exec.Cmd) (string, string) {
	b.agentMessageMu.Lock()
	defer b.agentMessageMu.Unlock()
	b.mu.Lock()
	superseded := expected != nil && b.cmd != expected
	b.mu.Unlock()
	if superseded {
		return "", ""
	}
	b.clientReqMu.Lock()
	defer b.clientReqMu.Unlock()
	b.seenClientRequests = nil
	b.clientReqs.Range(func(key, value any) bool {
		cr := value.(*clientRequest)
		cr.retired = true
		cr.cancel = true
		b.resolveClientRequestLocked(key.(string), cr)
		return true
	})
	b.mu.Lock()
	if act := b.activeSessionLocked(); act != nil {
		b.rememberSessionLocked(act.SessionID, act.Cwd)
	}
	lastID, lastCwd := b.lastSessionID, b.lastSessionCwd
	b.cmd = nil
	b.stdin = nil
	b.ready = false
	b.bootOK = false
	b.standby = false
	b.agentInfo = nil
	b.authMeta = nil
	for _, s := range b.sessions {
		if s.compact != nil && !s.compact.started.IsZero() {
			b.publishCompact(s.SessionID, protocol.CompactFailed, map[string]any{"error": reason})
		}
		if s.done != nil {
			close(s.done)
		}
	}
	b.sessions = make(map[string]*SessionState)
	b.commandUpdates = nil
	// Agent 进程已死：观察到的回合全部作废（没有进程还会发来
	// turn_completed 收口）。
	b.turns = make(map[string]*observedTurn)
	b.activeSessionID = ""
	// Agent 进程已死：队列是 agent 内存态，重启即清空 —— 快照缓存
	// 一并作废，避免 /api/queue/status 回放过期队列。
	b.queueSnapshots = nil
	b.queueEdits = nil
	// 重试去重记忆随 agent 进程一起作废：上一个进程里的回合已经不存在，
	// 此时 FE 的重试应当真的跑一次，而不是被当成重复静默吞掉。
	b.promptedIDs = nil
	b.promptedFIFO = nil
	b.liveTools = make(map[string]*liveToolResolver)
	// lastSessionID / lastSessionCwd intentionally survive.
	if b.cancelRd != nil {
		b.cancelRd()
		b.cancelRd = nil
	}
	b.mu.Unlock()
	log.Printf("[Capri-host] agent state reset (reason=%s)", reason)
	b.failAllPending(fmt.Errorf("grok 进程已退出或不可用"))
	b.broadcastRosterChange()
	return lastID, lastCwd
}
