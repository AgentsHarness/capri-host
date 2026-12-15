package acp

import (
	"context"
	"encoding/hex"
	"encoding/json"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (b *Bridge) WorkspaceSummaries(ctx context.Context, limit *int) (any, error) {
	if limit != nil {
		return b.XaiCall(ctx, "x.ai/session_summaries/workspace_list_recent", map[string]any{"limit": *limit})
	}
	return b.XaiCall(ctx, "x.ai/session_summaries/workspace_list", map[string]any{})
}

// SessionExtensions binds the provider's typed operations at construction.
// Never take an ACP method or a native session ID from the action payload.
func (b *Bridge) SessionExtensions() []protocol.Extension {
	return []protocol.Extension{
		{Name: "memory/list", Capability: capri.GrokMemory, Run: func(ctx context.Context, source protocol.HistorySource, _ json.RawMessage) (any, error) {
			return b.MemoryList(ctx, source.NativeID)
		}},
		{Name: "memory/flush", Capability: capri.GrokMemoryManage, Idle: true, Run: func(ctx context.Context, source protocol.HistorySource, _ json.RawMessage) (any, error) {
			return b.MemoryFlush(ctx, source.NativeID)
		}},
		{Name: "memory/dream", Capability: capri.GrokMemoryManage, Idle: true, Run: func(ctx context.Context, source protocol.HistorySource, _ json.RawMessage) (any, error) {
			return b.MemoryDream(ctx, source.NativeID)
		}},
		{Name: "memory/toggle", Capability: capri.GrokMemoryManage, Run: b.toggleMemory},
		{Name: "memory/rewrite", Capability: capri.GrokMemoryManage, Idle: true, Run: b.rewriteMemory},
		{Name: "memory/forget", Capability: capri.GrokMemoryManage, Run: b.forgetMemory},
		{Name: "recap", Capability: capri.GrokRecap, Run: func(ctx context.Context, source protocol.HistorySource, raw json.RawMessage) (any, error) {
			var params struct {
				Auto bool `json:"auto"`
			}
			if err := json.Unmarshal(raw, &params); err != nil {
				return nil, protocol.ErrInvalid
			}
			return b.Recap(ctx, source.NativeID, params.Auto)
		}},
	}
}

func (b *Bridge) toggleMemory(ctx context.Context, source protocol.HistorySource, raw json.RawMessage) (any, error) {
	var params struct {
		Enabled *bool `json:"enabled"`
	}
	if json.Unmarshal(raw, &params) != nil || params.Enabled == nil {
		return nil, &HTTPError{Code: 400, Msg: "需要 enabled"}
	}
	return b.MemoryToggle(ctx, source.NativeID, *params.Enabled)
}

func (b *Bridge) rewriteMemory(ctx context.Context, source protocol.HistorySource, raw json.RawMessage) (any, error) {
	var params struct {
		RawText        string `json:"rawText"`
		ContextSummary string `json:"contextSummary"`
	}
	if json.Unmarshal(raw, &params) != nil || params.RawText == "" {
		return nil, &HTTPError{Code: 400, Msg: "需要 rawText"}
	}
	return b.MemoryRewrite(ctx, source.NativeID, params.RawText, params.ContextSummary)
}

func (b *Bridge) forgetMemory(ctx context.Context, source protocol.HistorySource, raw json.RawMessage) (any, error) {
	var params struct {
		Path                string `json:"path"`
		ExpectedContentHash string `json:"expectedContentHash"`
	}
	if json.Unmarshal(raw, &params) != nil || params.Path == "" {
		return nil, &HTTPError{Code: 400, Msg: "需要 path"}
	}
	// Preserve the caller's preview digest. The store verifies it before deletion.
	if digest, err := hex.DecodeString(params.ExpectedContentHash); err != nil || len(digest) != 32 {
		return nil, &HTTPError{Code: 400, Msg: "需要 expectedContentHash（BLAKE3 十六进制）"}
	}
	return b.MemoryForget(ctx, source.NativeID, params.Path, params.ExpectedContentHash)
}
