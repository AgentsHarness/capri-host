package server

import (
	"context"
	"net/http"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// ── Worktree（x.ai/git/worktree/*，camelCase）────────────────────────

// handleWorktreeRemove — POST /api/extensions/grok/git/worktree/remove {worktreePath?,
// idOrPath?, force?, dryRun?} → 同名 wire 方法（worktreePath/idOrPath 至少
// 其一）。
func (s *Server) handleWorktreeRemove(w http.ResponseWriter, r *http.Request) {
	var body struct {
		WorktreePath string `json:"worktreePath,omitempty"`
		IDOrPath     string `json:"idOrPath,omitempty"`
		Force        bool   `json:"force,omitempty"`
		DryRun       bool   `json:"dryRun,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.WorktreePath == "" && body.IDOrPath == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 worktreePath 或 idOrPath"})
		return
	}
	params := map[string]any{"force": body.Force, "dryRun": body.DryRun}
	if body.WorktreePath != "" {
		params["worktreePath"] = body.WorktreePath
	}
	if body.IDOrPath != "" {
		params["idOrPath"] = body.IDOrPath
	}
	s.xaiCall(w, r, "x.ai/git/worktree/remove", params)
}

// handleWorktreeApply — POST /api/extensions/grok/git/worktree/apply {worktreePath, mode?} →
// x.ai/git/worktree/apply {sessionId, worktreePath, mode?}（worktreePath
// 必填；mode 缺省 "overwrite"）。
func (s *Server) handleWorktreeApply(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID    string `json:"sessionId"`
		WorktreePath string `json:"worktreePath"`
		Mode         string `json:"mode,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.WorktreePath == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 worktreePath"})
		return
	}
	params := map[string]any{"sessionId": body.SessionID, "worktreePath": body.WorktreePath}
	if body.Mode != "" {
		params["mode"] = body.Mode
	}
	s.xaiCall(w, r, "x.ai/git/worktree/apply", params)
}

// handleWorktreeCreateFromWorktree — POST /api/extensions/grok/git/worktree/create-from-worktree
// {sourceWorktreePath, newSessionId, copyMode?, gitRef?, worktreeType?,
// label?} → x.ai/git/worktree/create_from_worktree（无 sessionId 字段）。
func (s *Server) handleWorktreeCreateFromWorktree(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SourceWorktreePath string `json:"sourceWorktreePath"`
		NewSessionID       string `json:"newSessionId"`
		CopyMode           string `json:"copyMode,omitempty"`
		GitRef             string `json:"gitRef,omitempty"`
		WorktreeType       string `json:"worktreeType,omitempty"`
		Label              string `json:"label,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.SourceWorktreePath == "" || body.NewSessionID == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 sourceWorktreePath 和 newSessionId"})
		return
	}
	params := map[string]any{
		"sourceWorktreePath": body.SourceWorktreePath,
		"newSessionId":       body.NewSessionID,
	}
	if body.CopyMode != "" {
		params["copyMode"] = body.CopyMode
	}
	if body.GitRef != "" {
		params["gitRef"] = body.GitRef
	}
	if body.WorktreeType != "" {
		params["worktreeType"] = body.WorktreeType
	}
	if body.Label != "" {
		params["label"] = body.Label
	}
	s.xaiCall(w, r, "x.ai/git/worktree/create_from_worktree", params)
}

// handleWorktreeCreateFromWorktreeSync — POST
// /api/extensions/grok/git/worktree/create-from-worktree-sync（参数同上）→
// x.ai/git/worktree/create_from_worktree_sync（同步变体）。
func (s *Server) handleWorktreeCreateFromWorktreeSync(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SourceWorktreePath string `json:"sourceWorktreePath"`
		NewSessionID       string `json:"newSessionId"`
		CopyMode           string `json:"copyMode,omitempty"`
		GitRef             string `json:"gitRef,omitempty"`
		WorktreeType       string `json:"worktreeType,omitempty"`
		Label              string `json:"label,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.SourceWorktreePath == "" || body.NewSessionID == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 sourceWorktreePath 和 newSessionId"})
		return
	}
	params := map[string]any{
		"sourceWorktreePath": body.SourceWorktreePath,
		"newSessionId":       body.NewSessionID,
	}
	if body.CopyMode != "" {
		params["copyMode"] = body.CopyMode
	}
	if body.GitRef != "" {
		params["gitRef"] = body.GitRef
	}
	if body.WorktreeType != "" {
		params["worktreeType"] = body.WorktreeType
	}
	if body.Label != "" {
		params["label"] = body.Label
	}
	s.xaiCall(w, r, "x.ai/git/worktree/create_from_worktree_sync", params)
}

func (s *Server) handleWorktreeResumeSession(w http.ResponseWriter, r *http.Request) {
	var req capri.WorktreeResumeRequest
	if readJSON(r, &req) != nil || req.SourceCwd == "" || req.SessionID == "" {
		writeProtocolError(w, protocol.ErrInvalid)
		return
	}
	if !s.checkHistoryWorkspace(w, req.SessionID, req.SourceCwd) {
		return
	}
	if !s.workspaceCapabilities().Worktree {
		writeProtocolError(w, protocol.ErrUnsupported)
		return
	}
	controller, ok := s.bridge.(protocol.WorktreeResumer)
	if !ok {
		writeProtocolError(w, protocol.ErrUnsupported)
		return
	}
	result, err := controller.ResumeWorktree(context.WithoutCancel(r.Context()), req)
	if err != nil {
		writeAgentError(w, "git/worktree/resume-session", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": result})
}

// handleWorktreeList — POST /api/extensions/grok/git/worktree/list {repo?, type?,
// includeAll?} → x.ai/git/worktree/list（grok 的 WorktreeListReq：
// repo? / type?（小写数组键）/ include_all?；双发 include_all 与 includeAll）。
func (s *Server) handleWorktreeList(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Repo       string   `json:"repo,omitempty"`
		Types      []string `json:"type,omitempty"`
		IncludeAll bool     `json:"includeAll,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	params := map[string]any{}
	if body.Repo != "" {
		params["repo"] = body.Repo
	}
	if len(body.Types) > 0 {
		params["type"] = body.Types
	}
	if body.IncludeAll {
		params["include_all"] = true
		params["includeAll"] = true
	}
	s.xaiCall(w, r, "x.ai/git/worktree/list", params)
}

// handleWorktreeShow — POST /api/extensions/grok/git/worktree/show {idOrPath} →
// x.ai/git/worktree/show {idOrPath}（必填）。
func (s *Server) handleWorktreeShow(w http.ResponseWriter, r *http.Request) {
	var body struct {
		IDOrPath string `json:"idOrPath"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.IDOrPath == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 idOrPath"})
		return
	}
	s.xaiCall(w, r, "x.ai/git/worktree/show", map[string]any{"idOrPath": body.IDOrPath})
}

// handleWorktreeDetach — POST /api/extensions/grok/git/worktree/detach {idOrPath, allowCopy?}
// → x.ai/git/worktree/detach {idOrPath, allowCopy?}。
func (s *Server) handleWorktreeDetach(w http.ResponseWriter, r *http.Request) {
	var body struct {
		IDOrPath  string `json:"idOrPath"`
		AllowCopy bool   `json:"allowCopy,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.IDOrPath == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 idOrPath"})
		return
	}
	params := map[string]any{"idOrPath": body.IDOrPath}
	if body.AllowCopy {
		params["allowCopy"] = true
	}
	s.xaiCall(w, r, "x.ai/git/worktree/detach", params)
}

// handleWorktreeSalvage — POST /api/extensions/grok/git/worktree/salvage {idOrPath, out}
// → x.ai/git/worktree/salvage {idOrPath, out}。
func (s *Server) handleWorktreeSalvage(w http.ResponseWriter, r *http.Request) {
	var body struct {
		IDOrPath string `json:"idOrPath"`
		Out      string `json:"out"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.IDOrPath == "" || body.Out == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 idOrPath 和 out"})
		return
	}
	s.xaiCall(w, r, "x.ai/git/worktree/salvage", map[string]any{
		"idOrPath": body.IDOrPath,
		"out":      body.Out,
	})
}

// handleWorktreeCleanArtifacts — POST /api/extensions/grok/git/worktree/clean-artifacts {idOrPath}
// → x.ai/git/worktree/clean-artifacts {idOrPath}。
func (s *Server) handleWorktreeCleanArtifacts(w http.ResponseWriter, r *http.Request) {
	var body struct {
		IDOrPath string `json:"idOrPath"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.IDOrPath == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 idOrPath"})
		return
	}
	s.xaiCall(w, r, "x.ai/git/worktree/clean-artifacts", map[string]any{
		"idOrPath": body.IDOrPath,
	})
}

// handleWorktreeGc — POST /api/extensions/grok/git/worktree/gc {dryRun?, maxAge?, force?} →
// x.ai/git/worktree/gc（maxAge 为 "7d"/"24h"/"30m"/"60s" 时长串）。
func (s *Server) handleWorktreeGc(w http.ResponseWriter, r *http.Request) {
	var body struct {
		DryRun bool   `json:"dryRun,omitempty"`
		MaxAge string `json:"maxAge,omitempty"`
		Force  bool   `json:"force,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	params := map[string]any{"dryRun": body.DryRun, "force": body.Force}
	if body.MaxAge != "" {
		params["maxAge"] = body.MaxAge
	}
	s.xaiCall(w, r, "x.ai/git/worktree/gc", params)
}

// handleWorktreeDbStats — POST /api/extensions/grok/git/worktree/db/stats →
// x.ai/git/worktree/db/stats（无参）。
func (s *Server) handleWorktreeDbStats(w http.ResponseWriter, r *http.Request) {
	s.xaiCall(w, r, "x.ai/git/worktree/db/stats", map[string]any{})
}

// handleWorktreeDbRebuild — POST /api/extensions/grok/git/worktree/db/rebuild →
// x.ai/git/worktree/db/rebuild（无参）。
func (s *Server) handleWorktreeDbRebuild(w http.ResponseWriter, r *http.Request) {
	s.xaiCall(w, r, "x.ai/git/worktree/db/rebuild", map[string]any{})
}

// handleWorktreeDbPath — POST /api/extensions/grok/git/worktree/db/path →
// x.ai/git/worktree/db/path（无参）。
func (s *Server) handleWorktreeDbPath(w http.ResponseWriter, r *http.Request) {
	s.xaiCall(w, r, "x.ai/git/worktree/db/path", map[string]any{})
}
