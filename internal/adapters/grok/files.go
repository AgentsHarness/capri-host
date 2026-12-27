package grok

import (
	"context"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// Grok resolves relative paths against the selected session, including paths
// inside a worktree. Keep that session resident while the CLI resolves them.
func (d *Driver) fsCall(ctx context.Context, req protocol.ExtensionRequest, method string, params map[string]any) (map[string]any, error) {
	if req.SessionID != "" {
		release, err := d.ReserveSessionAction(ctx, req.SessionID, req.SessionCwd)
		if err != nil {
			return nil, err
		}
		defer release()
		params["sessionId"] = req.SessionID
	}
	return d.xaiCall(ctx, method, params)
}

func (d *Driver) fsReadWithOptions(method string) protocol.ProviderHandler {
	return func(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
		var body map[string]any
		if err := req.Decode(&body); err != nil {
			return nil, err
		}
		if path, _ := body["path"].(string); path == "" {
			return nil, badRequest("需要 path")
		}
		return d.fsCall(ctx, req, method, body)
	}
}
