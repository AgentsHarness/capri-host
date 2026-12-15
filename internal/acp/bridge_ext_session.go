package acp

import "context"

// Preserve the original Grok response, including vendor-specific fields.
func (b *Bridge) SessionDetails(ctx context.Context, id string) (any, error) {
	if id == "" {
		return nil, &HTTPError{Code: 404, Msg: "会话不存在"}
	}
	return b.XaiCall(ctx, "x.ai/session/info", map[string]any{WireSessionID: id})
}

func (b *Bridge) SessionUsage(ctx context.Context, id string) (any, error) {
	if id == "" {
		return nil, &HTTPError{Code: 404, Msg: "会话不存在"}
	}
	return b.XaiCall(ctx, "x.ai/session/usage", map[string]any{WireSessionID: id})
}
