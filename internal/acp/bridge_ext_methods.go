package acp

import (
	"context"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// ── x.ai client → agent extension methods ──────────────────────────
//
// Extension requests use the "_" prefix wire convention (same as
// _x.ai/session/updates above); the agent's decoder strips it and routes
// the remainder to the extension handler.

// ReserveSessionAction pins the selected attachment across multi-step native
// operations. A process pin alone still allows session/close between calls.
func (b *Bridge) ReserveSessionAction(ctx context.Context, id, cwd string) (func(), error) {
	if id == "" || cwd == "" {
		return nil, protocol.ErrInvalid
	}
	if err := b.pinProcess(ctx); err != nil {
		return nil, err
	}
	b.mu.Lock()
	s := b.sessions[id]
	missing := s == nil || s.Cwd != cwd
	if missing || s.closing || s.historyWrite {
		b.mu.Unlock()
		b.unpinProcess()
		if missing {
			return nil, protocol.ErrNotFound
		}
		return nil, protocol.ErrBusy
	}
	s.extensionUsers++
	unloaded := s.unloaded
	b.mu.Unlock()
	release := func() {
		b.mu.Lock()
		s.extensionUsers--
		b.mu.Unlock()
		b.unpinProcess()
	}
	if unloaded {
		if err := b.ensureResident(ctx, id); err != nil {
			release()
			return nil, err
		}
	}
	return release, nil
}

// XaiCall sends a client→agent x.ai extension request with the official
// "_" wire prefix ("_x.ai/<method>") and preserves the result envelope.
// Session defaulting rule: if params contains "sessionId" or "session_id"
// whose value is "" (empty string), it is replaced with the active
// session's id; when no session is active this returns HTTPError 404.
// Keys absent from params are left absent. 60s timeout.
// The result is the JSON-RPC result VERBATIM (any JSON value): most x.ai
// methods return an object, but workspace_list_recent returns a bare
// array — coercing it to a map would swallow the data into {}.
func (b *Bridge) XaiCall(ctx context.Context, method string, params map[string]any) (any, error) {
	if err := b.acquireProcess(ctx); err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	if params == nil {
		params = map[string]any{}
	}
	for _, k := range []string{kSessionID, kSessionIDS} {
		if v, ok := params[k].(string); ok && v == "" {
			sid := b.resolveSessionID("")
			if sid == "" {
				return nil, &HTTPError{Code: 404, Msg: "暂无活动会话"}
			}
			params[k] = sid
		}
	}
	result, err := b.requestRaw(ctx, "_"+method, params, 60*time.Second)
	if method == "x.ai/skills/toggle" {
		// The provider's disabled-name list applies to every workspace.
		b.mu.Lock()
		b.commandUpdates = nil
		b.mu.Unlock()
	}
	return result, err
}

// XaiNotify sends a client→agent x.ai extension NOTIFICATION (fire-and-forget,
// no JSON-RPC id) with the official "_" wire prefix. The agent's decoder
// strips "_" and routes the remainder to its ext_notification handler —
// the transport for methods that have NO ext_method arm and no response
// (x.ai/queue/*, x.ai/toggle_plan_mode, x.ai/permissions/reset, …; TUI
// parity: xai-grok-pager app/effects/mod.rs sends these as ExtNotification).
// Session defaulting matches XaiCall: an empty "sessionId"/"session_id" in
// params is replaced with the active session's id; when no session is
// active this returns HTTPError 404. Note: the agent's ext_notification
// handlers read only "sessionId" on this rail — "session_id" is a dead key
// (kept in the loop purely for XaiCall parity). The host resolves the id
// itself — a notification carries no response, so XaiCall's request-side
// auto-fill cannot apply. Returns {ok:true} once the line is written; the
// agent's authoritative state comes back via its re-broadcasts (e.g. queue
// → x.ai/queue/changed).
func (b *Bridge) XaiNotify(ctx context.Context, method string, params map[string]any) (map[string]any, error) {
	if err := b.acquireProcess(ctx); err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	if params == nil {
		params = map[string]any{}
	}
	for _, k := range []string{kSessionID, kSessionIDS} {
		if v, ok := params[k].(string); ok && v == "" {
			sid := b.resolveSessionID("")
			if sid == "" {
				return nil, &HTTPError{Code: 404, Msg: "暂无活动会话"}
			}
			params[k] = sid
		}
	}
	if strings.HasPrefix(method, "x.ai/queue/") {
		return b.notifyQueue(method, params)
	}
	if err := b.write(map[string]any{
		kJSONRPC: "2.0",
		kMethod:  "_" + method,
		kParams:  params,
	}); err != nil {
		return nil, err
	}
	return map[string]any{"ok": true}, nil
}

// QueueStatus returns the cached most-recent x.ai/queue/changed snapshot
// for a session (nil when the host has not seen any queue broadcast for it
// since this process started, e.g. after an agent restart). The agent's
// prompt queue is in-memory only — never persisted, never replayed on
// session/load — so this cache is the only way for a client to re-align its
// queue mirror after loading a session. The returned map is a deep clone:
// callers may serialize it without racing the live broadcast handler.
func (b *Bridge) QueueStatus(sessionID string) map[string]any {
	if sessionID == "" {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.queueSnapshots == nil {
		return nil
	}
	snap, ok := b.queueSnapshots[sessionID]
	if !ok {
		return nil
	}
	if cloned, ok := cloneAny(snap).(map[string]any); ok {
		return cloned
	}
	return nil
}

// RenameSession updates the selected native session and its roster title.
func (b *Bridge) RenameSession(ctx context.Context, sid, title string) (map[string]any, error) {
	if sid == "" {
		return nil, &HTTPError{Code: 400, Msg: "需要 sessionId"}
	}
	if err := b.acquireProcess(ctx); err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	res, err := b.request(ctx, "_x.ai/session/rename", map[string]any{
		kSessionID: sid,
		kTitle:     title,
	}, 30*time.Second)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	if s := b.sessions[sid]; s != nil {
		s.Title = title
	}
	b.mu.Unlock()
	b.Broadcast(Event{
		kType:           "session_info",
		kSessionID:      sid,
		"title":         title,
		"titleIsManual": true,
	})
	b.broadcastRosterChange()
	return res, nil
}

// Recap fires x.ai/recap (fire-and-forget "where was I" summary; the recap
// arrives later as a SessionRecap session/update). Returns the ack.
// Recap calls x.ai/recap: {sessionId, auto} — triggers a session recap.
// Empty sessionId resolves to the active session (404 when none is active).
func (b *Bridge) Recap(ctx context.Context, sessionID string, auto bool) (map[string]any, error) {
	sessionID, err := b.acquireSession(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	return b.request(ctx, "_x.ai/recap", map[string]any{
		kSessionID: sessionID,
		"auto":     auto,
	}, 30*time.Second)
}

// SubagentCancel stops a subagent owned by the specified session.
func (b *Bridge) SubagentCancel(ctx context.Context, sessionID, subagentID string) (map[string]any, error) {
	if sessionID == "" {
		return nil, &HTTPError{Code: 400, Msg: "需要 sessionId"}
	}
	if err := b.acquireProcess(ctx); err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	return b.request(ctx, "_x.ai/subagent/cancel", map[string]any{
		kSessionID:   sessionID,
		"subagentId": subagentID,
	}, 30*time.Second)
}

// TaskKill sends a native task ID and its owning session to Grok.
//
// source 是 agent 侧 TaskKillSource 的 wire 名（clientUi / teardown），它决定
// 任务收尾时 agent 要不要为这条终止唤醒模型；空 = 不上 wire，由 agent 用它的
// 缺省值。宿主不猜语义，原样转发。
func (b *Bridge) TaskKill(ctx context.Context, sessionID, taskID, source string) (map[string]any, error) {
	if sessionID == "" {
		return nil, &HTTPError{Code: 400, Msg: "需要 sessionId"}
	}
	if err := b.acquireProcess(ctx); err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	params := map[string]any{
		kSessionID: sessionID,
		"taskId":   taskID,
	}
	if source != "" {
		params["source"] = source
	}
	return b.request(ctx, "_x.ai/task/kill", params, 30*time.Second)
}

// TaskList calls x.ai/task/list: {sessionId} → {tasks: [TaskSnapshot…]}.
// Each snapshot includes output/command so the FE block viewer can show
// live stdout (TUI OpenBlockViewer for BgTask).
func (b *Bridge) TaskList(ctx context.Context, sessionID string) (map[string]any, error) {
	if sessionID == "" {
		return nil, &HTTPError{Code: 400, Msg: "需要 sessionId"}
	}
	if err := b.acquireProcess(ctx); err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	return b.request(ctx, "_x.ai/task/list", map[string]any{kSessionID: sessionID}, 30*time.Second)
}

// SessionDelete allows time for native worktree cleanup.
func (b *Bridge) SessionDelete(ctx context.Context, sessionID string) (map[string]any, error) {
	if err := b.acquireProcess(ctx); err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	release, err := b.reserveClose(sessionID)
	if err != nil {
		return nil, err
	}
	defer release()
	return b.deleteSession(ctx, sessionID, "")
}

func (b *Bridge) DeleteVisibleSession(ctx context.Context, id, cwd string) error {
	if err := b.pinProcess(ctx); err != nil {
		return err
	}
	defer b.unpinProcess()
	actual, release, err := b.reserveVisibleDelete(id)
	if err != nil {
		return err
	}
	defer release()
	if actual == "" {
		actual, err = b.visibleSummaryCwd(ctx, id)
		if err != nil {
			return err
		}
	}
	if !protocol.SameWorkspace(actual, cwd) {
		return protocol.ErrConflict
	}
	if err := b.ensureBooted(ctx); err != nil {
		return err
	}
	_, err = b.deleteSession(ctx, id, actual)
	return err
}

func (b *Bridge) deleteSession(ctx context.Context, sessionID, cwd string) (map[string]any, error) {
	params := map[string]any{kSessionID: sessionID}
	if cwd != "" {
		params["cwd"] = cwd
	}
	sessRes, err := b.request(ctx, "_x.ai/session/delete", params, 60*time.Second)
	if err != nil {
		return nil, err
	}
	if _, err := nativeResult(sessRes); err != nil {
		return nil, err
	}
	// Clear roster and last-session pointers only after native confirmation.
	b.releaseExitedTerminals(ctx, sessionID)
	b.mu.Lock()
	b.forgetSessionLocked(sessionID)
	b.mu.Unlock()
	b.broadcastRosterChange()
	return sessRes, nil
}

// SchedulerDelete calls x.ai/scheduler/delete: {sessionId, taskId} — stops
// a scheduled task (sessionId defaults to the active one).
func (b *Bridge) SchedulerDelete(ctx context.Context, sessionID, taskID string) (map[string]any, error) {
	if err := b.acquireProcess(ctx); err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	b.mu.Lock()
	act := b.activeSessionLocked()
	if sessionID == "" && act != nil {
		sessionID = act.SessionID
	}
	b.mu.Unlock()
	if sessionID == "" {
		return nil, &HTTPError{Code: 404, Msg: "暂无活动会话"}
	}
	return b.request(ctx, "_x.ai/scheduler/delete", map[string]any{
		kSessionID: sessionID,
		"taskId":   taskID,
	}, 30*time.Second)
}
