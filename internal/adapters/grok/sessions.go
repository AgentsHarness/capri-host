package grok

import (
	"context"

	"github.com/AgentsHarness/capri-host/internal/grokapi"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// handleSessionSearch — {query, cwd?, limit?, offset?, includeContent?}
// （camelCase，与 grok 侧 session_search.rs 一致）。
func (d *Driver) handleSessionSearch(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Query          string `json:"query"`
		Cwd            string `json:"cwd"`
		Limit          *int   `json:"limit"`
		Offset         *int   `json:"offset"`
		IncludeContent *bool  `json:"includeContent"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.Query == "" {
		return nil, badRequest("需要 query")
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
	return d.xaiCall(ctx, "x.ai/session/search", params)
}

// handlePromptHistory — {cwd?, sessionId?}；wire snake_case（cwd / session_id）。
func (d *Driver) handlePromptHistory(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Cwd string `json:"cwd"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	params := map[string]any{}
	if body.Cwd != "" {
		params["cwd"] = body.Cwd
	}
	if req.SessionID != "" {
		params["session_id"] = req.SessionID
	}
	return d.xaiCall(ctx, "x.ai/prompt_history", params)
}

// Bind the side question to the tab that submitted it.
func (d *Driver) handleBtw(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Question string `json:"question"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.Question == "" {
		return nil, badRequest("需要 question")
	}
	params := sessionKey(grokapi.WireSessionID, req.SessionID)
	params["question"] = body.Question
	return d.xaiCall(ctx, "x.ai/btw", params)
}

func (d *Driver) handleWorkspacesList(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	// Optional x.ai/workspaces/list fields (camelCase, workspaces.rs):
	// pageSize/pageToken/query/kind — forwarded only when present (absent
	// = the existing no-arg request exactly).
	var body struct {
		PageSize  *int   `json:"pageSize,omitempty"`
		PageToken string `json:"pageToken,omitempty"`
		Query     string `json:"query,omitempty"`
		Kind      string `json:"kind,omitempty"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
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
	return d.xaiCall(ctx, "x.ai/workspaces/list", params)
}

// The provider expects session_id for this operation.
func (d *Driver) handleSessionShare(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	return d.xaiCall(ctx, "x.ai/share_session", sessionKey(grokapi.WireSessionIDS, req.SessionID))
}

// handleFeedback — {text}；wire 为 ClientFeedbackInput snake_case
// （session_id + feedback_text）。
func (d *Driver) handleFeedback(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Text string `json:"text"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.Text == "" {
		return nil, badRequest("需要 text")
	}
	return d.xaiCall(ctx, "x.ai/feedback", map[string]any{"session_id": req.SessionID, "feedback_text": body.Text})
}

// ── 会话（x.ai/session/*）────────────────────────────────────────────

// handleSessionStateExt — POST /api/extensions/grok/session/state {cwd} →
// x.ai/session/state {sessionId, cwd}（camelCase，两者必填）。与宿主侧 /api/session-state 不同，此端点直通 agent。
func (d *Driver) handleSessionStateExt(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Cwd string `json:"cwd"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.Cwd == "" {
		return nil, badRequest("需要 cwd")
	}
	return d.xaiCall(ctx, "x.ai/session/state", map[string]any{"sessionId": req.SessionID, "cwd": body.Cwd})
}

// Grok skips imports whose destination already has a summary. The request's
// sessionId binds its workspace, while newSessionId names the restored copy.
func (d *Driver) handleSessionImport(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Cwd     string         `json:"cwd"`
		State   map[string]any `json:"state,omitempty"`
		Updates []any          `json:"updates,omitempty"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.Cwd == "" {
		return nil, badRequest("需要 cwd")
	}
	params := map[string]any{"sessionId": req.SessionID, "cwd": body.Cwd}
	if body.State != nil {
		params["state"] = body.State
	}
	if len(body.Updates) > 0 {
		params["updates"] = body.Updates
	}
	if req.NewSessionID == "" {
		return d.xaiCall(ctx, "x.ai/session/import", params)
	}
	if _, ok := body.State["summary"].(map[string]any); !ok {
		return nil, badRequest("会话状态需要包含 summary 对象")
	}
	params["sessionId"] = req.NewSessionID
	// The native check and the final summary write are separate filesystem
	// operations. Serialize concurrent imports until the summary is committed.
	d.importMu.Lock()
	defer d.importMu.Unlock()
	result, err := d.nativeObject(ctx, "x.ai/session/import", params)
	if err != nil {
		return nil, err
	}
	if result["imported"] == false {
		return nil, &protocol.HTTPError{Code: 409, Msg: "该会话已存在，请换用新的会话 ID"}
	}
	result["newSessionId"] = req.NewSessionID
	return map[string]any{"ok": true, "result": result}, nil
}

// handleSessionRepair — POST /api/extensions/grok/session-repair {dryRun?} →
// x.ai/session/repair {sessionId, dryRun?}（camelCase；dryRun 缺省 false）。
func (d *Driver) handleSessionRepair(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		DryRun *bool `json:"dryRun,omitempty"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	params := map[string]any{"sessionId": req.SessionID}
	if body.DryRun != nil {
		params["dryRun"] = *body.DryRun
	}
	return d.xaiCall(ctx, "x.ai/session/repair", params)
}

// handleSessionUpdateMcpServers — POST /api/extensions/grok/session-update-mcp-servers
// {mcpServers} → x.ai/session/update_mcp_servers {sessionId, mcpServers}
// （camelCase；mcpServers 为 ACP McpServer 数组）。
func (d *Driver) handleSessionUpdateMcpServers(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		MCPServers []map[string]any `json:"mcpServers"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.MCPServers == nil {
		return nil, badRequest("需要 mcpServers")
	}
	return d.xaiCall(ctx, "x.ai/session/update_mcp_servers", map[string]any{
		"sessionId":  req.SessionID,
		"mcpServers": body.MCPServers,
	})
}

// handleSessionAddLocalWorkspace — POST /api/extensions/grok/session-add-local-workspace
// {meta?} → x.ai/session/add_local_workspace {sessionId, meta?}（camelCase）。
func (d *Driver) handleSessionAddLocalWorkspace(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Meta map[string]any `json:"meta,omitempty"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	params := map[string]any{"sessionId": req.SessionID}
	if body.Meta != nil {
		params["meta"] = body.Meta
	}
	return d.xaiCall(ctx, "x.ai/session/add_local_workspace", params)
}

// handleSessionResolveWorktreeResume — POST
// /api/extensions/grok/session-resolve-worktree-resume {cwd} →
// x.ai/session/resolve_local_for_worktree_resume {sessionId, cwd}
// （camelCase，两者必填）。
func (d *Driver) handleSessionResolveWorktreeResume(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Cwd string `json:"cwd"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.Cwd == "" {
		return nil, badRequest("需要 cwd")
	}
	return d.xaiCall(ctx, "x.ai/session/resolve_local_for_worktree_resume", map[string]any{
		"sessionId": req.SessionID,
		"cwd":       body.Cwd,
	})
}

// handleSessionRehydrate — POST /api/extensions/grok/session-rehydrate {sourceCwd, repoRoot,
// worktreePath?} → x.ai/session/rehydrate {sessionId, sourceCwd, repoRoot,
// worktreePath?}（camelCase；sourceCwd/repoRoot 必填）。
func (d *Driver) handleSessionRehydrate(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		SourceCwd    string `json:"sourceCwd"`
		RepoRoot     string `json:"repoRoot"`
		WorktreePath string `json:"worktreePath,omitempty"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.SourceCwd == "" || body.RepoRoot == "" {
		return nil, badRequest("需要 sourceCwd 和 repoRoot")
	}
	params := map[string]any{"sessionId": req.SessionID, "sourceCwd": body.SourceCwd, "repoRoot": body.RepoRoot}
	if body.WorktreePath != "" {
		params["worktreePath"] = body.WorktreePath
	}
	return d.xaiCall(ctx, "x.ai/session/rehydrate", params)
}

func (d *Driver) handleRosterList(ctx context.Context, _ protocol.ExtensionRequest) (map[string]any, error) {
	result, err := d.RosterList(ctx)
	if err != nil {
		return nil, err
	}
	return map[string]any{"ok": true, "result": result}, nil
}

// ── 会话摘要（x.ai/session_summaries/*）───────────────────────────────

func (d *Driver) handleSessionSummariesSessionList(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		WorkspaceDirectory string `json:"workspaceDirectory"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.WorkspaceDirectory == "" {
		return nil, badRequest("需要 workspaceDirectory")
	}
	rows, err := d.SessionSummaries(ctx, body.WorkspaceDirectory)
	if err != nil {
		return nil, err
	}
	return map[string]any{"ok": true, "result": map[string]any{"session_summaries": rows}}, nil
}
