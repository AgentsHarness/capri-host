package server

import (
	"net/http"

	"github.com/AgentsHarness/capri-host/internal/grokapi"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// http_ext_session.go — 会话扩展端点：生命周期/元信息/历史摘要、插话（btw/interject/feedback）、子代理查询。

// ── 官方 ACP 补齐 ─────────────────────────────────────────────────────

// handleSessionResume — POST /api/session-resume {sessionId, cwd, meta?} →
// ResumeSession. sessionId/cwd are required (400); the optional meta map
// (client-supplied seeds) is forwarded as the session/resume params `_meta`
// (the session-load analog), omitted when absent.
func (s *Server) handleSessionResume(w http.ResponseWriter, r *http.Request) {
	var body capri.LoadRequest
	if !readBody(w, r, &body) {
		return
	}
	if body.SessionID == "" || body.Cwd == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 sessionId 和 cwd"})
		return
	}
	res, err := s.bridge.ResumeSession(r.Context(), body.SessionID, body.Cwd, body.Meta)
	if err != nil {
		writeAgentError(w, "session/resume", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": res})
}

func (s *Server) handleSessionClose(w http.ResponseWriter, r *http.Request) {
	var body capri.Target
	if !readBody(w, r, &body) || !requireTarget(w, body.SessionID) {
		return
	}
	res, err := s.bridge.CloseSession(r.Context(), body.SessionID)
	if err != nil {
		writeAgentError(w, "session/close", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": res})
}

// ── 会话 / 历史 / 子代理 ───────────────────────────────────────────────

// handleSessionSearch — {query, cwd?, limit?, offset?, includeContent?}
// （camelCase，与 grok 侧 session_search.rs 一致）。
func (s *Server) handleSessionSearch(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Query          string `json:"query"`
		Cwd            string `json:"cwd"`
		Limit          *int   `json:"limit"`
		Offset         *int   `json:"offset"`
		IncludeContent *bool  `json:"includeContent"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.Query == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 query"})
		return
	}
	params := map[string]any{"query": body.Query}
	if body.Cwd != "" {
		params["cwd"] = body.Cwd
	}
	if body.Limit != nil {
		params["limit"] = *body.Limit
	}
	if body.Offset != nil {
		params["offset"] = *body.Offset
	}
	if body.IncludeContent != nil {
		params["includeContent"] = *body.IncludeContent
	}
	s.xaiCall(w, r, "x.ai/session/search", params)
}

func (s *Server) handleSessionsList(w http.ResponseWriter, r *http.Request) {
	s.xaiCall(w, r, "x.ai/sessions/list", map[string]any{})
}

// handlePromptHistory — {cwd?, sessionId?}；wire snake_case（cwd / session_id）。
func (s *Server) handlePromptHistory(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Cwd       string `json:"cwd"`
		SessionID string `json:"sessionId"`
	}
	if !readBody(w, r, &body) {
		return
	}
	params := map[string]any{}
	if body.Cwd != "" {
		params["cwd"] = body.Cwd
	}
	if body.SessionID != "" {
		params["session_id"] = body.SessionID
	}
	s.xaiCall(w, r, "x.ai/prompt_history", params)
}

// Bind the side question to the tab that submitted it.
func (s *Server) handleBtw(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID string `json:"sessionId"`
		Question  string `json:"question"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.Question == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 question"})
		return
	}
	params := sessionKey(grokapi.WireSessionID, body.SessionID)
	params["question"] = body.Question
	s.xaiCall(w, r, "x.ai/btw", params)
}

func (s *Server) handleWorkspacesList(w http.ResponseWriter, r *http.Request) {
	// Optional x.ai/workspaces/list fields (camelCase, workspaces.rs):
	// pageSize/pageToken/query/kind — forwarded only when present (absent
	// = the existing no-arg request exactly).
	var body struct {
		PageSize  *int   `json:"pageSize,omitempty"`
		PageToken string `json:"pageToken,omitempty"`
		Query     string `json:"query,omitempty"`
		Kind      string `json:"kind,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	params := map[string]any{}
	if body.PageSize != nil {
		params["pageSize"] = *body.PageSize
	}
	if body.PageToken != "" {
		params["pageToken"] = body.PageToken
	}
	if body.Query != "" {
		params["query"] = body.Query
	}
	if body.Kind != "" {
		params["kind"] = body.Kind
	}
	s.xaiCall(w, r, "x.ai/workspaces/list", params)
}

// The provider expects session_id for this operation.
func (s *Server) handleSessionShare(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID string `json:"sessionId"`
	}
	if !readBody(w, r, &body) {
		return
	}
	s.xaiCall(w, r, "x.ai/share_session", sessionKey(grokapi.WireSessionIDS, body.SessionID))
}

// handleFeedback — {text}；wire 为 ClientFeedbackInput snake_case
// （session_id + feedback_text）。
func (s *Server) handleFeedback(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID string `json:"sessionId"`
		Text      string `json:"text"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.Text == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 text"})
		return
	}
	s.xaiCall(w, r, "x.ai/feedback", map[string]any{"session_id": body.SessionID, "feedback_text": body.Text})
}

// ── 会话（x.ai/session/*）────────────────────────────────────────────

// handleSessionStateExt — POST /api/extensions/grok/session/state {cwd} →
// x.ai/session/state {sessionId, cwd}（camelCase，两者必填）。与宿主侧 /api/session-state 不同，此端点直通 agent。
func (s *Server) handleSessionStateExt(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID string `json:"sessionId"`
		Cwd       string `json:"cwd"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.Cwd == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 cwd"})
		return
	}
	s.xaiCall(w, r, "x.ai/session/state", map[string]any{"sessionId": body.SessionID, "cwd": body.Cwd})
}

// handleSessionImport — POST /api/extensions/grok/session-import {cwd, state?, updates?} →
// x.ai/session/import {sessionId, cwd, state?, updates?}（camelCase）。
func (s *Server) handleSessionImport(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID string         `json:"sessionId"`
		Cwd       string         `json:"cwd"`
		State     map[string]any `json:"state,omitempty"`
		Updates   []any          `json:"updates,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.Cwd == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 cwd"})
		return
	}
	params := map[string]any{"sessionId": body.SessionID, "cwd": body.Cwd}
	if body.State != nil {
		params["state"] = body.State
	}
	if len(body.Updates) > 0 {
		params["updates"] = body.Updates
	}
	s.xaiCall(w, r, "x.ai/session/import", params)
}

// handleSessionRepair — POST /api/extensions/grok/session-repair {dryRun?} →
// x.ai/session/repair {sessionId, dryRun?}（camelCase；dryRun 缺省 false）。
func (s *Server) handleSessionRepair(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID string `json:"sessionId"`
		DryRun    *bool  `json:"dryRun,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	params := map[string]any{"sessionId": body.SessionID}
	if body.DryRun != nil {
		params["dryRun"] = *body.DryRun
	}
	s.xaiCall(w, r, "x.ai/session/repair", params)
}

// handleSessionUpdateMcpServers — POST /api/extensions/grok/session-update-mcp-servers
// {mcpServers} → x.ai/session/update_mcp_servers {sessionId, mcpServers}
// （camelCase；mcpServers 为 ACP McpServer 数组）。
func (s *Server) handleSessionUpdateMcpServers(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID  string           `json:"sessionId"`
		MCPServers []map[string]any `json:"mcpServers"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.MCPServers == nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 mcpServers"})
		return
	}
	s.xaiCall(w, r, "x.ai/session/update_mcp_servers", map[string]any{
		"sessionId":  body.SessionID,
		"mcpServers": body.MCPServers,
	})
}

// handleSessionAddLocalWorkspace — POST /api/extensions/grok/session-add-local-workspace
// {meta?} → x.ai/session/add_local_workspace {sessionId, meta?}（camelCase）。
func (s *Server) handleSessionAddLocalWorkspace(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID string         `json:"sessionId"`
		Meta      map[string]any `json:"meta,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	params := map[string]any{"sessionId": body.SessionID}
	if body.Meta != nil {
		params["meta"] = body.Meta
	}
	s.xaiCall(w, r, "x.ai/session/add_local_workspace", params)
}

// handleSessionResolveWorktreeResume — POST
// /api/extensions/grok/session-resolve-worktree-resume {cwd} →
// x.ai/session/resolve_local_for_worktree_resume {sessionId, cwd}
// （camelCase，两者必填）。
func (s *Server) handleSessionResolveWorktreeResume(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID string `json:"sessionId"`
		Cwd       string `json:"cwd"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.Cwd == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 cwd"})
		return
	}
	s.xaiCall(w, r, "x.ai/session/resolve_local_for_worktree_resume", map[string]any{
		"sessionId": body.SessionID,
		"cwd":       body.Cwd,
	})
}

// handleSessionRehydrate — POST /api/extensions/grok/session-rehydrate {sourceCwd, repoRoot,
// worktreePath?} → x.ai/session/rehydrate {sessionId, sourceCwd, repoRoot,
// worktreePath?}（camelCase；sourceCwd/repoRoot 必填）。
func (s *Server) handleSessionRehydrate(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID    string `json:"sessionId"`
		SourceCwd    string `json:"sourceCwd"`
		RepoRoot     string `json:"repoRoot"`
		WorktreePath string `json:"worktreePath,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.SourceCwd == "" || body.RepoRoot == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 sourceCwd 和 repoRoot"})
		return
	}
	params := map[string]any{"sessionId": body.SessionID, "sourceCwd": body.SourceCwd, "repoRoot": body.RepoRoot}
	if body.WorktreePath != "" {
		params["worktreePath"] = body.WorktreePath
	}
	s.xaiCall(w, r, "x.ai/session/rehydrate", params)
}

// ── 会话摘要（x.ai/session_summaries/*）───────────────────────────────

// handleSessionSummariesSessionList — POST /api/extensions/grok/session-summaries/session-list
// {workspaceDirectory} → x.ai/session_summaries/session_list
// {workspace_directory}（SNAKE_CASE — 结构体无 rename 属性）。
func (s *Server) handleSessionSummariesSessionList(w http.ResponseWriter, r *http.Request) {
	var body struct {
		WorkspaceDirectory string `json:"workspaceDirectory"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.WorkspaceDirectory == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 workspaceDirectory"})
		return
	}
	s.xaiCall(w, r, "x.ai/session_summaries/session_list", map[string]any{
		"workspace_directory": body.WorkspaceDirectory,
	})
}

// registerExtSessionRoutes 注册本域路由（路由与实现同址）。
func (s *Server) registerExtSessionRoutes(mux extensionRoutes) {
	mux.HandleFunc("POST "+capri.GrokSessionSearchPath, capri.GrokHistorySearch, s.handleSessionSearch)
	mux.HandleFunc("POST "+capri.GrokSessionsListPath, capri.GrokSessions, s.handleSessionsList)
	mux.HandleFunc("POST "+capri.GrokPromptHistoryPath, capri.GrokSessions, s.handlePromptHistory)
	mux.HandleFunc("POST "+capri.GrokBtwPath, capri.GrokBtw, s.handleBtw)
	mux.HandleFunc("POST "+capri.GrokWorkspacesListPath, capri.GrokSessions, s.handleWorkspacesList)
	mux.HandleFunc("POST "+capri.GrokSessionSharePath, capri.GrokSessionsManage, s.handleSessionShare)
	mux.HandleFunc("POST "+capri.GrokFeedbackPath, capri.GrokFeedback, s.handleFeedback)
	// ── x.ai 扩展直通（会话域，原第二批端点）──
	mux.HandleFunc("POST "+capri.GrokSessionStatePath, capri.GrokSessions, s.handleSessionStateExt)
	mux.HandleFunc("POST "+capri.GrokSessionImportPath, capri.GrokSessionsManage, s.handleSessionImport)
	mux.HandleFunc("POST "+capri.GrokSessionRepairPath, capri.GrokSessionsManage, s.handleSessionRepair)
	mux.HandleFunc("POST "+capri.GrokSessionUpdateMCPServersPath, capri.GrokMcpManage, s.handleSessionUpdateMcpServers)
	mux.HandleFunc("POST "+capri.GrokSessionAddLocalWorkspacePath, capri.GrokSessionsManage, s.handleSessionAddLocalWorkspace)
	mux.HandleFunc("POST "+capri.GrokSessionResolveWorktreeResumePath, capri.GrokSessions, s.handleSessionResolveWorktreeResume)
	mux.HandleFunc("POST "+capri.GrokSessionRehydratePath, capri.GrokSessionsManage, s.handleSessionRehydrate)
	mux.HandleFunc("POST "+capri.GrokSessionSummariesSessionListPath, capri.GrokSessions, s.handleSessionSummariesSessionList)
}
