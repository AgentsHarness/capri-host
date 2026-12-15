package grok

import (
	"context"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// ── Worktree（x.ai/git/worktree/*，camelCase）────────────────────────

// handleWorktreeRemove — POST /api/extensions/grok/git/worktree/remove {worktreePath?,
// idOrPath?, force?, dryRun?} → 同名 wire 方法（worktreePath/idOrPath 至少
// 其一）。
func (d *Driver) handleWorktreeRemove(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		WorktreePath string `json:"worktreePath,omitempty"`
		IDOrPath     string `json:"idOrPath,omitempty"`
		Force        bool   `json:"force,omitempty"`
		DryRun       bool   `json:"dryRun,omitempty"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.WorktreePath == "" && body.IDOrPath == "" {
		return nil, badRequest("需要 worktreePath 或 idOrPath")
	}
	params := map[string]any{"force": body.Force, "dryRun": body.DryRun}
	if body.WorktreePath != "" {
		params["worktreePath"] = body.WorktreePath
	}
	if body.IDOrPath != "" {
		params["idOrPath"] = body.IDOrPath
	}
	return d.xaiCall(ctx, "x.ai/git/worktree/remove", params)
}

// handleWorktreeApply — POST /api/extensions/grok/git/worktree/apply {worktreePath, mode?} →
// x.ai/git/worktree/apply {sessionId, worktreePath, mode?}（worktreePath
// 必填；mode 缺省 "overwrite"）。
func (d *Driver) handleWorktreeApply(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		WorktreePath string `json:"worktreePath"`
		Mode         string `json:"mode,omitempty"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.WorktreePath == "" {
		return nil, badRequest("需要 worktreePath")
	}
	params := map[string]any{"sessionId": req.SessionID, "worktreePath": body.WorktreePath}
	if body.Mode != "" {
		params["mode"] = body.Mode
	}
	return d.xaiCall(ctx, "x.ai/git/worktree/apply", params)
}

// handleWorktreeCreateFromWorktree — POST /api/extensions/grok/git/worktree/create-from-worktree
// {sourceWorktreePath, newSessionId, copyMode?, gitRef?, worktreeType?,
// label?} → x.ai/git/worktree/create_from_worktree（无 sessionId 字段）。
func (d *Driver) handleWorktreeCreateFromWorktree(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		SourceWorktreePath string `json:"sourceWorktreePath"`

		CopyMode     string `json:"copyMode,omitempty"`
		GitRef       string `json:"gitRef,omitempty"`
		WorktreeType string `json:"worktreeType,omitempty"`
		Label        string `json:"label,omitempty"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.SourceWorktreePath == "" || req.NewSessionID == "" {
		return nil, badRequest("需要 sourceWorktreePath 和 newSessionId")
	}
	params := map[string]any{
		"sourceWorktreePath": body.SourceWorktreePath,
		"newSessionId":       req.NewSessionID,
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
	return d.xaiCall(ctx, "x.ai/git/worktree/create_from_worktree", params)
}

// handleWorktreeCreateFromWorktreeSync — POST
// /api/extensions/grok/git/worktree/create-from-worktree-sync（参数同上）→
// x.ai/git/worktree/create_from_worktree_sync（同步变体）。
func (d *Driver) handleWorktreeCreateFromWorktreeSync(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		SourceWorktreePath string `json:"sourceWorktreePath"`

		CopyMode     string `json:"copyMode,omitempty"`
		GitRef       string `json:"gitRef,omitempty"`
		WorktreeType string `json:"worktreeType,omitempty"`
		Label        string `json:"label,omitempty"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.SourceWorktreePath == "" || req.NewSessionID == "" {
		return nil, badRequest("需要 sourceWorktreePath 和 newSessionId")
	}
	params := map[string]any{
		"sourceWorktreePath": body.SourceWorktreePath,
		"newSessionId":       req.NewSessionID,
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
	return d.xaiCall(ctx, "x.ai/git/worktree/create_from_worktree_sync", params)
}

// handleWorktreeList — POST /api/extensions/grok/git/worktree/list {repo?, type?,
// includeAll?} → x.ai/git/worktree/list（grok 的 WorktreeListReq：
// repo? / type?（小写数组键）/ include_all?；双发 include_all 与 includeAll）。
func (d *Driver) handleWorktreeList(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Repo       string   `json:"repo,omitempty"`
		Types      []string `json:"type,omitempty"`
		IncludeAll bool     `json:"includeAll,omitempty"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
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
	return d.xaiCall(ctx, "x.ai/git/worktree/list", params)
}

// handleWorktreeShow — POST /api/extensions/grok/git/worktree/show {idOrPath} →
// x.ai/git/worktree/show {idOrPath}（必填）。
func (d *Driver) handleWorktreeShow(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		IDOrPath string `json:"idOrPath"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.IDOrPath == "" {
		return nil, badRequest("需要 idOrPath")
	}
	return d.xaiCall(ctx, "x.ai/git/worktree/show", map[string]any{"idOrPath": body.IDOrPath})
}

// handleWorktreeDetach — POST /api/extensions/grok/git/worktree/detach {idOrPath, allowCopy?}
// → x.ai/git/worktree/detach {idOrPath, allowCopy?}。
func (d *Driver) handleWorktreeDetach(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		IDOrPath  string `json:"idOrPath"`
		AllowCopy bool   `json:"allowCopy,omitempty"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.IDOrPath == "" {
		return nil, badRequest("需要 idOrPath")
	}
	params := map[string]any{"idOrPath": body.IDOrPath}
	if body.AllowCopy {
		params["allowCopy"] = true
	}
	return d.xaiCall(ctx, "x.ai/git/worktree/detach", params)
}

// handleWorktreeSalvage — POST /api/extensions/grok/git/worktree/salvage {idOrPath, out}
// → x.ai/git/worktree/salvage {idOrPath, out}。
func (d *Driver) handleWorktreeSalvage(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		IDOrPath string `json:"idOrPath"`
		Out      string `json:"out"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.IDOrPath == "" || body.Out == "" {
		return nil, badRequest("需要 idOrPath 和 out")
	}
	return d.xaiCall(ctx, "x.ai/git/worktree/salvage", map[string]any{
		"idOrPath": body.IDOrPath,
		"out":      body.Out,
	})
}

// handleWorktreeCleanArtifacts — POST /api/extensions/grok/git/worktree/clean-artifacts {idOrPath}
// → x.ai/git/worktree/clean-artifacts {idOrPath}。
func (d *Driver) handleWorktreeCleanArtifacts(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		IDOrPath string `json:"idOrPath"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.IDOrPath == "" {
		return nil, badRequest("需要 idOrPath")
	}
	return d.xaiCall(ctx, "x.ai/git/worktree/clean-artifacts", map[string]any{
		"idOrPath": body.IDOrPath,
	})
}

// handleWorktreeGc — POST /api/extensions/grok/git/worktree/gc {dryRun?, maxAge?, force?} →
// x.ai/git/worktree/gc（maxAge 为 "7d"/"24h"/"30m"/"60s" 时长串）。
func (d *Driver) handleWorktreeGc(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		DryRun bool   `json:"dryRun,omitempty"`
		MaxAge string `json:"maxAge,omitempty"`
		Force  bool   `json:"force,omitempty"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	params := map[string]any{"dryRun": body.DryRun, "force": body.Force}
	if body.MaxAge != "" {
		params["maxAge"] = body.MaxAge
	}
	return d.xaiCall(ctx, "x.ai/git/worktree/gc", params)
}

// handleWorktreeDbStats — POST /api/extensions/grok/git/worktree/db/stats →
// x.ai/git/worktree/db/stats（无参）。
func (d *Driver) handleWorktreeDbStats(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	return d.xaiCall(ctx, "x.ai/git/worktree/db/stats", map[string]any{})
}

// handleWorktreeDbRebuild — POST /api/extensions/grok/git/worktree/db/rebuild →
// x.ai/git/worktree/db/rebuild（无参）。
func (d *Driver) handleWorktreeDbRebuild(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	return d.xaiCall(ctx, "x.ai/git/worktree/db/rebuild", map[string]any{})
}

// handleWorktreeDbPath — POST /api/extensions/grok/git/worktree/db/path →
// x.ai/git/worktree/db/path（无参）。
func (d *Driver) handleWorktreeDbPath(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	return d.xaiCall(ctx, "x.ai/git/worktree/db/path", map[string]any{})
}
