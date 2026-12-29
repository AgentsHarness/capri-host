package acp

import (
	"context"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-hub/wire/session"
)

// ── admin extension methods (memory / plan / permissions / MCP) ─

// resolveSessionID returns the given sessionId, or the active session's id
// when empty ("" when no session is active).
func (b *Bridge) resolveSessionID(sessionID string) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	act := b.activeSessionLocked()
	if sessionID == "" && act != nil {
		return act.SessionID
	}
	return sessionID
}

// Session-scoped commands require a resident actor as well as a live pipe.
func (b *Bridge) acquireSession(ctx context.Context, id string) (string, error) {
	if err := b.acquireProcess(ctx); err != nil {
		return "", err
	}
	id = b.resolveSessionID(id)
	if id == "" {
		b.unpinProcess()
		return "", &HTTPError{Code: 404, Msg: "暂无活动会话"}
	}
	if err := b.ensureResident(ctx, id); err != nil {
		b.unpinProcess()
		return "", err
	}
	return id, nil
}

// MemoryFlush calls x.ai/memory/flush: {session_id} — persists the session's
// memory (sessionId defaults to the active session). The agent's request
// struct is plain snake_case (`session_id`), so the host must NOT send the
// camelCase `sessionId` key it accepts elsewhere.
// No host deadline: the run is an LLM summary whose length the agent owns, and
// the pager's own /flush waits for the same reply without a deadline. A 30s
// cap returned "memory flush 超时" while the flush was still running.
func (b *Bridge) MemoryFlush(ctx context.Context, sessionID string) (map[string]any, error) {
	sessionID, err := b.acquireSession(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	return b.request(ctx, "_x.ai/memory/flush", map[string]any{
		kSessionIDS: sessionID,
	}, 0)
}

// MemoryRewrite calls x.ai/memory/rewrite: {sessionId, rawText, contextSummary}
// — rewrites the session's memory from the given text. The agent's request
// struct is camelCase with all three fields required; the host must forward
// rawText/contextSummary or the call fails with invalid params.
// No host deadline, same as flush/dream: the rewrite is an LLM call and the
// pager runs it through the same no-deadline memory command helper.
func (b *Bridge) MemoryRewrite(ctx context.Context, sessionID, rawText, contextSummary string) (map[string]any, error) {
	sessionID, err := b.acquireSession(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	return b.request(ctx, "_x.ai/memory/rewrite", map[string]any{
		kSessionID:       sessionID,
		"rawText":        rawText,
		"contextSummary": contextSummary,
	}, 0)
}

// MemoryList calls x.ai/memory/list: {sessionId} → the /memory modal's
// listing ({files, enabled, disabled_reason?, capture_enabled, dream_enabled}).
// The agent's request struct is camelCase here — unlike flush/dream — so the
// host must send `sessionId`, not `session_id`.
func (b *Bridge) MemoryList(ctx context.Context, sessionID string) (map[string]any, error) {
	sessionID, err := b.acquireSession(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	return b.request(ctx, "_x.ai/memory/list", map[string]any{
		kSessionID: sessionID,
	}, 30*time.Second)
}

// MemoryToggle calls x.ai/memory/toggle: {sessionId, enabled} — flips the
// session's memory without running a prompt turn. `enabled` is mandatory in
// the agent's request struct (a missing key is an invalid-params error, not
// a default), so it is a plain bool here and the HTTP layer rejects a body
// that omits it.
func (b *Bridge) MemoryToggle(ctx context.Context, sessionID string, enabled bool) (map[string]any, error) {
	sessionID, err := b.acquireSession(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	return b.request(ctx, "_x.ai/memory/toggle", map[string]any{
		kSessionID: sessionID,
		"enabled":  enabled,
	}, 30*time.Second)
}

// MemoryDream calls x.ai/memory/dream: {session_id} — runs memory
// consolidation and returns {disposition, observation_count,
// topics_affected}. The agent reuses the flush request struct, so this one is
// snake_case (`session_id`) while list/toggle above are camelCase.
// No host deadline, same as MemoryFlush: consolidation is model work and the
// pager waits for it without a cap.
func (b *Bridge) MemoryDream(ctx context.Context, sessionID string) (map[string]any, error) {
	sessionID, err := b.acquireSession(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	return b.request(ctx, "_x.ai/memory/dream", map[string]any{
		kSessionIDS: sessionID,
	}, 0)
}

// MemoryForget calls x.ai/memory/forget: {sessionId, path, expectedContentHash}
// — deletes one note listed by MemoryList. The hash is the client's evidence of
// what it previewed (BLAKE3 hex): the store refuses to delete bytes that no
// longer match, so the caller must hash exactly the text it showed the user
// (the pager does the same in views/memory_modal.rs). camelCase, unlike
// flush/dream.
func (b *Bridge) MemoryForget(ctx context.Context, sessionID, path, expectedContentHash string) (map[string]any, error) {
	sessionID, err := b.acquireSession(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	return b.request(ctx, "_x.ai/memory/forget", map[string]any{
		kSessionID:            sessionID,
		"path":                path,
		"expectedContentHash": expectedContentHash,
	}, 30*time.Second)
}

// SetSessionPlan explicitly sets a session's plan mode via ACP session/set_mode
// ("plan" / "default") and broadcasts the updated modes snapshot.
func (b *Bridge) SetSessionPlan(ctx context.Context, sessionID string, wantPlan bool) error {
	sessionID, err := b.acquireSession(ctx, sessionID)
	if err != nil {
		return err
	}
	defer b.unpinProcess()
	newMode := "default"
	if wantPlan {
		newMode = "plan"
	}
	if _, err := b.request(ctx, "session/set_mode", map[string]any{
		kSessionID: sessionID,
		"modeId":   newMode,
	}, 30*time.Second); err != nil {
		return err
	}
	b.mu.Lock()
	var modes any
	if act := b.sessions[sessionID]; act != nil {
		mm, ok := act.modes.(map[string]any)
		if !ok || mm == nil {
			mm = map[string]any{}
			act.modes = mm
		}
		delete(mm, "current_mode_id")
		mm[kCurrentModeId] = newMode
		modes = act.modesSnapshot()
	} else {
		modes = map[string]any{kCurrentModeId: newMode, "plan": wantPlan, "permission": canonicalGrokPermission(b.permMode)}
	}
	b.mu.Unlock()
	b.Broadcast(Event{
		kType:      "modes_update",
		"modes":    modes,
		kSessionID: sessionID,
	})
	return nil
}

// TogglePlanMode switches the session's plan mode on/off using the standard
// ACP session/set_mode RPC ("plan" ↔ "default"). Computing the target mode
// before sending the RPC prevents racing an agent current_mode_update echo and
// ensures Grok actually persists and toggles plan_mode state.
func (b *Bridge) TogglePlanMode(ctx context.Context, sessionID string) (map[string]any, error) {
	sessionID, err := b.acquireSession(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	b.mu.Lock()
	wantPlan := true
	if act := b.sessions[sessionID]; act != nil {
		if mm, ok := act.modes.(map[string]any); ok && currentModeIDOf(mm) == "plan" {
			wantPlan = false
		}
	}
	b.mu.Unlock()
	if err := b.SetSessionPlan(ctx, sessionID, wantPlan); err != nil {
		return nil, err
	}
	return map[string]any{"ok": true}, nil
}

// ValidateGrokPermission reports whether perm is an accepted canonical
// permission value for Grok's standard sessionModes contract.
func ValidateGrokPermission(perm string) bool {
	switch perm {
	case "", "normal", "auto", "always-approve":
		return true
	default:
		return false
	}
}

// ApplyRuntimeModes applies a standard ModePatch (permission and/or plan) to
// a Grok session and returns the updated RuntimeModes snapshot.
func (b *Bridge) ApplyRuntimeModes(ctx context.Context, sessionID string, patch session.ModePatch) (session.RuntimeModes, error) {
	var empty session.RuntimeModes
	if patch.AgentPreset != "" {
		return empty, protocol.ErrUnsupported
	}
	if !ValidateGrokPermission(patch.Permission) {
		return empty, protocol.ErrInvalid
	}
	if patch.Permission != "" {
		if _, err := b.SetPermissionMode(ctx, patch.Permission); err != nil {
			return empty, err
		}
	}
	if patch.Plan != nil {
		if err := b.SetSessionPlan(ctx, sessionID, *patch.Plan); err != nil {
			return empty, err
		}
	}
	return b.RuntimeModesSnapshot(sessionID), nil
}

// RuntimeModes serves standard /api/runtime-modes and /api/session/set-mode
// requests when the HTTP server runs directly against a Bridge.
func (b *Bridge) RuntimeModes(ctx context.Context, req session.RuntimeModesRequest, patch *session.ModePatch) (session.RuntimeModes, error) {
	var empty session.RuntimeModes
	if req.RuntimeID != "" && req.RuntimeID != "grok" {
		return empty, protocol.ErrNotFound
	}
	if patch == nil {
		if req.SessionID != "" {
			b.mu.Lock()
			_, exists := b.sessions[req.SessionID]
			b.mu.Unlock()
			if !exists {
				return empty, protocol.ErrNotFound
			}
		}
		return b.RuntimeModesSnapshot(req.SessionID), nil
	}
	if req.SessionID == "" || (patch.Permission == "" && patch.Plan == nil && patch.AgentPreset == "") {
		return empty, protocol.ErrInvalid
	}
	b.mu.Lock()
	_, exists := b.sessions[req.SessionID]
	b.mu.Unlock()
	if !exists {
		return empty, protocol.ErrNotFound
	}
	return b.ApplyRuntimeModes(ctx, req.SessionID, *patch)
}

// PermissionsReset sends x.ai/permissions/reset: {sessionId} — clears the
// remembered permission decisions. Like toggle_plan_mode the agent only
// handles it as a notification, and it resets ALL resident sessions
// (ignoring the sessionId — the agent's handler iterates every session,
// with no client/session scoping), so the host writes it without a
// JSON-RPC id. Frontends should treat it as process-global.
func (b *Bridge) PermissionsReset(ctx context.Context, sessionID string) (map[string]any, error) {
	res, err := b.XaiNotify(ctx, "x.ai/permissions/reset", map[string]any{kSessionID: sessionID})
	if err != nil {
		return nil, err
	}
	b.Broadcast(Event{kType: "permissions_reset"})
	return res, nil
}

// SetPermissionMode sends x.ai/yolo_mode_changed as a fire-and-forget
// notification — the agent's permission-mode switch channel (ask / auto /
// always-approve). session/set_mode only understands the session-mode ids
// (plan / default / ask), so permission modes MUST go through this
// notification instead (TUI parity: the pager persists + fires the same
// payload).
//
// CLIENT-SCOPED, NOT per-session: the agent applies the notification to
// EVERY resident session of the sending client (no sessionId is sent;
// the agent's ext_notification handler matches on clientIdentifier when
// present, else all sessions). Frontends must treat a permission-mode
// change as process-global — every conversation's displayed mode flips
// together. 'normal' maps to the agent's 'ask' canonical; the
// unknown-id fallback is 'ask' too, so a stale frontend never dead-ends.
func (b *Bridge) SetPermissionMode(ctx context.Context, mode string) (map[string]any, error) {
	if err := b.pinProcess(ctx); err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	params := map[string]any{"yolo_mode": false, "auto_mode": false}
	switch mode {
	case "auto":
		params["auto_mode"] = true
		params["permission_mode"] = "auto"
	case "always-approve":
		params["yolo_mode"] = true
		params["permission_mode"] = "always-approve"
	default: // normal / ask / anything unknown → 普通（ask）模式
		params["permission_mode"] = "ask"
	}
	// Reconnecting clients may reseed permissions before the first actor exists.
	// Commit under the boot lock so a concurrent attach sees the new seed.
	permission := permissionModeFromParams(params)
	b.mu.Lock()
	cold := b.standby && !b.booting && b.bootError == ""
	if cold {
		b.recordPermissionModeLocked(permission)
	}
	b.mu.Unlock()
	if !cold {
		if err := b.ensureBooted(ctx); err != nil {
			return nil, err
		}
		if err := b.write(map[string]any{kJSONRPC: "2.0", kMethod: "_x.ai/yolo_mode_changed", kParams: params}); err != nil {
			return nil, err
		}
		b.recordPermissionMode(permission)
	}
	// Broadcast to all connected FE clients so every tab/device converges
	// immediately (the agent notification is fire-and-forget and does not echo).
	b.Broadcast(Event{kType: "yolo_mode_changed", kParams: params})
	return map[string]any{"ok": true}, nil
}

// permissionModeFromParams resolves the canonical permission mode
// (ask / auto / always-approve) out of a yolo_mode_changed params map —
// the same shape the FE and the agent echo use.
func permissionModeFromParams(params map[string]any) string {
	if p, ok := params["permission_mode"].(string); ok {
		switch p {
		case "always-approve", "always_approve", "yolo":
			return "always-approve"
		case "auto":
			return "auto"
		case "ask", "default", "normal", "plan":
			return "ask"
		}
	}
	if y, ok := params["yolo_mode"].(bool); ok && y {
		return "always-approve"
	}
	if a, ok := params["auto_mode"].(bool); ok && a {
		return "auto"
	}
	return "ask"
}

// recordPermissionMode stores the canonical permission mode (b.mu held).
// This is the host's process-global view of the agent's permission mode:
// it is written on every client-initiated toggle AND on every agent echo
// (agent-internal changes, e.g. /yolo, the enable-always-approve option),
// and re-applied on attach after a process idle stop.
func (b *Bridge) recordPermissionMode(mode string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.recordPermissionModeLocked(mode)
}

func (b *Bridge) recordPermissionModeLocked(mode string) {
	b.permMode = mode
	b.permRevision++
	for _, s := range b.sessions {
		if !s.unloaded {
			s.permissionMode = mode
		} else if s.restorePermission != "" {
			s.restorePermission = mode
		}
	}
}

// MCPList returns the bare registry for a runtime-only read. A caller
// requesting per-session state must supply the selected attachment.
func (b *Bridge) MCPList(ctx context.Context, src protocol.HistorySource) (map[string]any, error) {
	params := map[string]any{}
	if src.NativeID != "" {
		params[kSessionID] = src.NativeID
	}
	return b.mcpRequest(ctx, src, "_x.ai/mcp/list", params)
}

// MCPToggle targets the selected session for both server and tool switches.
func (b *Bridge) MCPToggle(ctx context.Context, src protocol.HistorySource, name, tool string, enabled bool) (map[string]any, error) {
	if src.NativeID == "" {
		return nil, &HTTPError{Code: 404, Msg: "暂无活动会话"}
	}
	method := "_x.ai/mcp/toggle"
	params := map[string]any{kSessionIDS: src.NativeID, "server_name": name, "enabled": enabled}
	if tool != "" {
		method = "_x.ai/mcp/toggle_tool"
		params["tool_name"] = tool
	}
	return b.mcpRequest(ctx, src, method, params)
}

func (b *Bridge) mcpRequest(ctx context.Context, src protocol.HistorySource, method string, params map[string]any) (map[string]any, error) {
	if src.NativeID == "" {
		if err := b.pinProcess(ctx); err != nil {
			return nil, err
		}
		defer b.unpinProcess()
	} else {
		release, err := b.ReserveSessionAction(ctx, src.NativeID, src.Cwd)
		if err != nil {
			return nil, err
		}
		defer release()
	}
	if err := b.ensureBooted(ctx); err != nil {
		return nil, err
	}
	reply, err := b.request(ctx, method, params, 30*time.Second)
	if err != nil {
		return nil, &protocol.MethodError{Method: method, Err: err}
	}
	return reply, nil
}

// MCPUpsert calls x.ai/mcp/upsert: {session_id, server_name, ...config} —
// adds or updates one MCP server. The agent expects the config flattened at
// the top level (command/args/env/cwd/url/…), NOT wrapped in a `server`
// object; `name` becomes `server_name`. Config keys are passed through
// verbatim.
func (b *Bridge) MCPUpsert(ctx context.Context, server map[string]any) (map[string]any, error) {
	sid, err := b.acquireSession(ctx, "")
	if err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	serverName, _ := server["name"].(string)
	params := make(map[string]any, len(server)+1)
	params[kSessionIDS] = sid
	params["server_name"] = serverName
	for k, v := range server {
		if k == "name" {
			continue
		}
		params[k] = v
	}
	return b.request(ctx, "_x.ai/mcp/upsert", params, 30*time.Second)
}

// MCPDelete calls x.ai/mcp/delete: {session_id, server_name} — removes one
// MCP server. Same snake_case contract as MCPToggle.
func (b *Bridge) MCPDelete(ctx context.Context, name string) (map[string]any, error) {
	sid, err := b.acquireSession(ctx, "")
	if err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	return b.request(ctx, "_x.ai/mcp/delete", map[string]any{
		kSessionIDS:   sid,
		"server_name": name,
	}, 30*time.Second)
}

// MCPAuthTrigger calls x.ai/mcp/auth_trigger: {session_id, server_name} —
// starts the OAuth flow for one MCP server. Same snake_case contract.
func (b *Bridge) MCPAuthTrigger(ctx context.Context, name string) (map[string]any, error) {
	sid, err := b.acquireSession(ctx, "")
	if err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	return b.request(ctx, "_x.ai/mcp/auth_trigger", map[string]any{
		kSessionIDS:   sid,
		"server_name": name,
	}, 30*time.Second)
}
