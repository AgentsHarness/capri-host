package server

import (
	"net/http"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (s *Server) handleGitCheckoutCommit(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Cwd          string `json:"cwd"`
		Commit       string `json:"commit"`
		StashIfDirty *bool  `json:"stashIfDirty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.Commit == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 commit"})
		return
	}
	params := gitRootParams(body.Cwd)
	params["commit"] = body.Commit
	if body.StashIfDirty != nil {
		params["stashIfDirty"] = *body.StashIfDirty
	}
	s.xaiCall(w, r, "x.ai/git/checkout_commit", params)
}

func (s *Server) handleGitCurrentCommit(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Cwd string `json:"cwd"`
	}
	if !readBody(w, r, &body) {
		return
	}
	s.xaiCall(w, r, "x.ai/git/current_commit", gitRootParams(body.Cwd))
}

func (s *Server) handlePRStatus(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Cwd    string `json:"cwd"`
		Branch string `json:"branch"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.Cwd == "" || body.Branch == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 cwd 和 branch"})
		return
	}
	s.xaiCall(w, r, "x.ai/pr/status", map[string]any{"cwd": body.Cwd, "branch": body.Branch})
}

// handleGitCheckoutSessionHead — POST /api/extensions/grok/git/checkout-session-head {cwd?,
// stashIfDirty?} → x.ai/git/checkout_session_head {sessionId, gitRoot?,
// stashIfDirty?}（sessionId 必填 → 填活动会话）。
func (s *Server) handleGitCheckoutSessionHead(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SessionID    string `json:"sessionId"`
		Cwd          string `json:"cwd"`
		StashIfDirty *bool  `json:"stashIfDirty,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	params := gitRootParams(body.Cwd)
	params["sessionId"] = body.SessionID
	if body.StashIfDirty != nil {
		params["stashIfDirty"] = *body.StashIfDirty
	}
	s.xaiCall(w, r, "x.ai/git/checkout_session_head", params)
}

// registerExtGitRoutes 注册本域路由（路由与实现同址）。
func (s *Server) registerExtGitRoutes(mux extensionRoutes) {
	mux.HandleFunc("POST "+capri.GrokGitCheckoutCommitPath, capri.GrokGitManage, s.handleGitCheckoutCommit)
	mux.HandleFunc("POST "+capri.GrokGitCurrentCommitPath, capri.GrokGit, s.handleGitCurrentCommit)
	mux.HandleFunc("POST "+capri.GrokPRStatusPath, capri.GrokGit, s.handlePRStatus)
	mux.HandleFunc("POST "+capri.GrokGitCheckoutSessionHeadPath, capri.GrokGitManage, s.handleGitCheckoutSessionHead)
	mux.HandleFunc("POST "+capri.GrokGitWorktreeRemovePath, capri.GrokGitManage, s.handleWorktreeRemove)
	mux.HandleFunc("POST "+capri.GrokGitWorktreeApplyPath, capri.GrokGitManage, s.handleWorktreeApply)
	mux.HandleFunc("POST "+capri.GrokGitWorktreeCreateFromWorktreePath, capri.GrokGitManage, s.handleWorktreeCreateFromWorktree)
	mux.HandleFunc("POST "+capri.GrokGitWorktreeCreateFromWorktreeSyncPath, capri.GrokGitManage, s.handleWorktreeCreateFromWorktreeSync)
	mux.HandleFunc("POST "+capri.GrokGitWorktreeListPath, capri.GrokGit, s.handleWorktreeList)
	mux.HandleFunc("POST "+capri.GrokGitWorktreeShowPath, capri.GrokGit, s.handleWorktreeShow)
	mux.HandleFunc("POST "+capri.GrokGitWorktreeDetachPath, capri.GrokGitManage, s.handleWorktreeDetach)
	mux.HandleFunc("POST "+capri.GrokGitWorktreeSalvagePath, capri.GrokGitManage, s.handleWorktreeSalvage)
	mux.HandleFunc("POST "+capri.GrokGitWorktreeCleanArtifactsPath, capri.GrokGitManage, s.handleWorktreeCleanArtifacts)
	mux.HandleFunc("POST "+capri.GrokGitWorktreeGCPath, capri.GrokGitManage, s.handleWorktreeGc)
	mux.HandleFunc("POST "+capri.GrokGitWorktreeDBStatsPath, capri.GrokGit, s.handleWorktreeDbStats)
	mux.HandleFunc("POST "+capri.GrokGitWorktreeDBRebuildPath, capri.GrokGitManage, s.handleWorktreeDbRebuild)
	mux.HandleFunc("POST "+capri.GrokGitWorktreeDBPathPath, capri.GrokGit, s.handleWorktreeDbPath)
}
