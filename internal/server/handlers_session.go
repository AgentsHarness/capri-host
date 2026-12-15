package server

import (
	"context"
	"net/http"
	"path/filepath"

	"github.com/AgentsHarness/capri-host/internal/gitinfo"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (s *Server) handleListSessions(w http.ResponseWriter, r *http.Request) {
	var body capri.ListSessionsOpts
	_ = readJSON(r, &body)
	sessions, nextCursor, meta, err := s.bridge.ListSessions(r.Context(), body)
	if err != nil {
		writeAgentError(w, "session/list", err)
		return
	}
	out := map[string]any{"ok": true, "sessions": sessions}
	// 响应游标与 `_meta` 原样透传（仅非空才带；absent key ≠ off）。
	if nextCursor != "" {
		out["nextCursor"] = nextCursor
	}
	if len(meta) > 0 {
		out["meta"] = meta
	}
	writeJSON(w, 200, out)
}

// handleSessionState — x.ai/session/state analog: host-side live state of
// one session (dashboard active/idle/awaiting classification).
func (s *Server) handleSessionState(w http.ResponseWriter, r *http.Request) {
	var body capri.Target
	_ = readJSON(r, &body)
	if body.SessionID == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 sessionId"})
		return
	}
	st := s.bridge.SessionStateOf(body.SessionID)
	if st == nil {
		writeJSON(w, 404, map[string]any{"ok": false, "error": "会话不在线（未在本进程创建/加载）"})
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "session": st})
}

// handleSessionLoad switches the active session to a historical one
// (session/load), so subsequent prompts continue that conversation.
func (s *Server) handleSessionLoad(w http.ResponseWriter, r *http.Request) {
	var body capri.LoadRequest
	if err := readJSON(r, &body); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if body.SessionID == "" || body.Cwd == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 sessionId 和 cwd"})
		return
	}
	sessRes, err := s.bridge.LoadSession(r.Context(), body.SessionID, body.Cwd, body.Meta)
	if err != nil {
		writeAgentError(w, "session/load", err)
		return
	}
	// Echo models / busy so the FE can update caption + spinner even if the
	// SSE ready/busy events race with historyLoading.
	out := map[string]any{"ok": true, "sessionId": body.SessionID}
	if sessRes != nil {
		if id, ok := sessRes["runtimeId"].(string); ok && id != "" {
			out["runtimeId"] = id
		}
		if m, ok := sessRes["models"]; ok && m != nil {
			out["models"] = m
		}
		if modes, ok := sessRes["modes"]; ok && modes != nil {
			out["modes"] = modes
		}
		if co, ok := sessRes["configOptions"]; ok && co != nil {
			out["configOptions"] = co
		}
		if busy, ok := sessRes["busy"].(bool); ok {
			out["busy"] = busy
			if sessRes["compacting"] == true {
				out["compacting"] = true
			}
		}
	}
	writeJSON(w, 200, out)
}

// handleSessionUpdates fetches a session's stored updates (message history)
// and returns them as raw envelopes. The frontend replays them locally
// (deterministic ordering, no SSE broadcast drops).
func (s *Server) handleSessionUpdates(w http.ResponseWriter, r *http.Request) {
	var body capri.UpdatesRequest
	if err := readJSON(r, &body); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if body.SessionID == "" || body.Cwd == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 sessionId 和 cwd"})
		return
	}
	page, err := s.bridge.SessionUpdates(r.Context(), body.SessionID, body.Cwd, body.SessionUpdatesOpts)
	if err != nil {
		writeAgentError(w, "session/updates", err)
		return
	}
	out := map[string]any{
		"ok":         true,
		"sessionId":  body.SessionID,
		"totalCount": page.TotalCount,
		"hasMore":    page.HasMore,
	}
	// Include an explicit null when the session has no current goal.
	out["goal"] = nil
	if engine, err := s.goals(body.Target, "", false, false); err == nil {
		if goal, err := engine.GoalStatus(body.SessionID); err == nil {
			out["goal"] = goal
		}
	}
	// Meta pages omit updates, distinguishing them from empty histories.
	if page.Projected != capri.DetailMeta {
		out["updates"] = page.Updates
	}
	if page.Projected != "" {
		out["projected"] = page.Projected
		out["omittedBytes"] = page.OmittedBytes
	}
	// promptStarts: pass through so FE can page history one user-turn at a
	// time (see chat.ts previousTurnWindow). Omit when empty — older agents
	// and pure offset/limit pages never set it.
	if len(page.PromptStarts) > 0 {
		out["promptStarts"] = page.PromptStarts
	}
	// promptPreviews：与 promptStarts 平行的轮次首行预览（用户消息目录用，
	// 本地归一化路径才有）。
	if len(page.PromptPreviews) > 0 {
		out["promptPreviews"] = page.PromptPreviews
	}
	// btw：/btw 侧问回放记录（本地归一化路径才有；见 SessionBtw）。
	if len(page.Btw) > 0 {
		out["btw"] = page.Btw
	}
	if body.Stream {
		// stream=true: the agent does not return the updates in this
		// response — the real data arrives as session_updates_chunk SSE
		// notifications. Mark the response so the FE knows this is the
		// stream ack (updates is empty by design); totalCount/hasMore are
		// still meaningful from the stream start.
		out["streamed"] = true
	}
	writeJSON(w, 200, out)
}

func (s *Server) handleGitInfo(w http.ResponseWriter, r *http.Request) {
	var body capri.Target
	if err := readJSON(r, &body); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if body.Cwd == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 cwd"})
		return
	}
	root, err := s.openWorkspace(workspaceRequest{SessionID: body.SessionID, Cwd: body.Cwd})
	if err != nil {
		writeProtocolError(w, err)
		return
	}
	defer root.Close()
	info := gitinfo.Local(root.Name())
	out := map[string]any{"ok": true, "sessionId": body.SessionID}
	for k, v := range info {
		out[k] = v
	}
	writeJSON(w, 200, out)
}

func (s *Server) handleSessionRename(w http.ResponseWriter, r *http.Request) {
	var body capri.RenameRequest
	if err := readJSON(r, &body); err != nil || body.Title == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 title"})
		return
	}
	if !requireTarget(w, body.SessionID) {
		return
	}
	res, err := s.bridge.RenameSession(r.Context(), body.SessionID, body.Title)
	if err != nil {
		writeAgentError(w, "session/rename", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": res})
}

// handleSessionInfo serves the given session's details on demand
// (TUI /session-info analog) — no client-side state reconstruction.
func (s *Server) handleSessionInfo(w http.ResponseWriter, r *http.Request) {
	var body capri.Target
	if !readBody(w, r, &body) || !requireTarget(w, body.SessionID) {
		return
	}
	info := s.bridge.SessionInfo(body.SessionID)
	if info == nil {
		writeJSON(w, 404, map[string]any{"ok": false, "error": "未知会话"})
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "session": info})
}

// handleSessionPlan serves the session's plan.md body (plan 模式正文) —
// the file the TUI's /view-plan reads. {sessionId, cwd} → {ok, content};
// 没有 plan 文件时 content 为空串（FE 显示空态），不是错误。
func (s *Server) handleSessionPlan(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID string `json:"sessionId"`
		Cwd       string `json:"cwd"`
	}
	if err := readJSON(r, &body); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if body.SessionID == "" || body.Cwd == "" {
		writeProtocolError(w, protocol.ErrInvalid)
		return
	}
	content, ok := s.grok.SessionPlan(body.SessionID, body.Cwd)
	if !ok {
		content = ""
	}
	writeJSON(w, 200, map[string]any{"ok": true, "content": content})
}

func (s *Server) handleSubagentCancel(w http.ResponseWriter, r *http.Request) {
	var body capri.ActivityRequest
	if err := readJSON(r, &body); err != nil || body.SubagentID == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 subagentId"})
		return
	}
	s.activityAction(w, r, body, capri.SubagentCancel)
}

// handleSubagentMessage sends a steering or queued message to an active child subagent
// via x.ai/subagent/message ({sessionId, agentAddress/subagentId, text/content, queue?}).
func (s *Server) handleSubagentMessage(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID    string `json:"sessionId"`
		AgentAddress string `json:"agentAddress,omitempty"`
		SubagentID   string `json:"subagentId,omitempty"`
		Text         string `json:"text,omitempty"`
		Content      []any  `json:"content,omitempty"`
		Queue        bool   `json:"queue,omitempty"`
	}
	if err := readJSON(r, &body); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "请求体 JSON 格式错误"})
		return
	}
	addr := body.AgentAddress
	if addr == "" {
		addr = body.SubagentID
	}
	if addr == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 agentAddress 或 subagentId"})
		return
	}
	var content []any
	if len(body.Content) > 0 {
		content = body.Content
	} else if body.Text != "" {
		content = []any{
			map[string]any{
				"type": "text",
				"text": body.Text,
			},
		}
	} else {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 text 或 content"})
		return
	}

	if !requireTarget(w, body.SessionID) {
		return
	}
	if _, ok := s.bridge.(nativeCatalog); ok || s.grok == nil {
		s.activityAction(w, r, capri.ActivityRequest{Target: capri.Target{SessionID: body.SessionID}}, capri.SubagentMessage)
		return
	}
	res, err := s.grok.SubagentMessage(r.Context(), body.SessionID, addr, body.Queue, content)
	if err != nil {
		writeAgentError(w, "x.ai/subagent/message", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": res})
}

func (s *Server) handleSessionDelete(w http.ResponseWriter, r *http.Request) {
	var body capri.Target
	if err := readJSON(r, &body); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if !requireTarget(w, body.SessionID) {
		return
	}
	res, err := s.bridge.SessionDelete(r.Context(), body.SessionID)
	if err != nil {
		writeAgentError(w, "session/delete", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": res})
}

// handleSchedulerDelete deletes a scheduled task via x.ai/scheduler/delete.
// Body: {sessionId, taskId}.
func (s *Server) handleSchedulerDelete(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID string `json:"sessionId"`
		TaskID    string `json:"taskId"`
	}
	if err := readJSON(r, &body); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if body.TaskID == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 taskId"})
		return
	}
	res, err := s.grok.SchedulerDelete(r.Context(), body.SessionID, body.TaskID)
	if err != nil {
		writeAgentError(w, "scheduler/delete", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": res})
}

func (s *Server) handleSessionCommands(w http.ResponseWriter, r *http.Request) {
	var target capri.CommandsRequest
	if !readBody(w, r, &target) {
		return
	}
	if target.SessionID == "" {
		writeProtocolError(w, protocol.ErrInvalid)
		return
	}
	state := s.bridge.SessionStateOf(target.SessionID)
	if !matchesCwd(state, target.Cwd) || (target.RuntimeID != "" && target.RuntimeID != state.RuntimeID) {
		writeProtocolError(w, protocol.ErrNotFound)
		return
	}
	controller, ok := s.bridge.(interface {
		SessionCommands(context.Context, string) ([]protocol.Command, error)
	})
	if !ok {
		writeProtocolError(w, protocol.ErrUnsupported)
		return
	}
	commands, err := controller.SessionCommands(r.Context(), target.SessionID)
	if err != nil {
		writeAgentError(w, "session/commands", err)
		return
	}
	if current := s.bridge.SessionStateOf(target.SessionID); current == nil || current.RuntimeID != state.RuntimeID || current.Cwd != state.Cwd {
		writeProtocolError(w, protocol.ErrConflict)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": commands})
}

func matchesCwd(state *capri.SessionState, cwd string) bool {
	return state != nil && (cwd == "" || filepath.Clean(cwd) == filepath.Clean(state.Cwd))
}

func (s *Server) handleSessionSummariesWorkspaceList(w http.ResponseWriter, r *http.Request) {
	s.workspaceSummaries(w, r, nil)
}

func (s *Server) handleSessionSummariesWorkspaceListRecent(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Limit *int `json:"limit"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.Limit == nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 limit"})
		return
	}
	s.workspaceSummaries(w, r, body.Limit)
}

func (s *Server) workspaceSummaries(w http.ResponseWriter, r *http.Request, limit *int) {
	catalog, ok := s.bridge.(workspaceCatalog)
	if !ok {
		writeProtocolError(w, protocol.ErrUnsupported)
		return
	}
	result, err := catalog.WorkspaceSummaries(r.Context(), limit)
	if err != nil {
		writeAgentError(w, r.URL.Path, err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": result})
}
