package grok

import (
	"context"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func (d *Driver) handleGitCheckoutCommit(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Cwd          string `json:"cwd"`
		Commit       string `json:"commit"`
		StashIfDirty *bool  `json:"stashIfDirty"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.Commit == "" {
		return nil, badRequest("需要 commit")
	}
	params := gitRootParams(body.Cwd)
	params["commit"] = body.Commit
	if body.StashIfDirty != nil {
		params["stashIfDirty"] = *body.StashIfDirty
	}
	return d.xaiCall(ctx, "x.ai/git/checkout_commit", params)
}

func (d *Driver) handleGitCurrentCommit(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Cwd string `json:"cwd"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	return d.xaiCall(ctx, "x.ai/git/current_commit", gitRootParams(body.Cwd))
}

func (d *Driver) handlePRStatus(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Cwd    string `json:"cwd"`
		Branch string `json:"branch"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.Cwd == "" || body.Branch == "" {
		return nil, badRequest("需要 cwd 和 branch")
	}
	return d.xaiCall(ctx, "x.ai/pr/status", map[string]any{"cwd": body.Cwd, "branch": body.Branch})
}

// handleGitCheckoutSessionHead — POST /api/extensions/grok/git/checkout-session-head {cwd?,
// stashIfDirty?} → x.ai/git/checkout_session_head {sessionId, gitRoot?,
// stashIfDirty?}（sessionId 由 Host 核对）。
func (d *Driver) handleGitCheckoutSessionHead(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Cwd          string `json:"cwd"`
		StashIfDirty *bool  `json:"stashIfDirty,omitempty"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	params := gitRootParams(body.Cwd)
	params["sessionId"] = req.SessionID
	if body.StashIfDirty != nil {
		params["stashIfDirty"] = *body.StashIfDirty
	}
	return d.xaiCall(ctx, "x.ai/git/checkout_session_head", params)
}
