package grok

import (
	"context"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// list 和 read_file 除必填 path 外还接收深度、文件大小等原生选项。
func (d *Driver) fsReadWithOptions(method string) protocol.ProviderHandler {
	return func(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
		var body map[string]any
		if err := req.Decode(&body); err != nil {
			return nil, err
		}
		if path, _ := body["path"].(string); path == "" {
			return nil, badRequest("需要 path")
		}
		return d.xaiCall(ctx, method, body)
	}
}

// exists 和 delete_file 只转发 path，忽略其他请求字段。
func (d *Driver) fsPathOnly(method string) protocol.ProviderHandler {
	return func(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
		var body struct {
			Path string `json:"path"`
		}
		if err := req.Decode(&body); err != nil {
			return nil, err
		}
		if body.Path == "" {
			return nil, badRequest("需要 path")
		}
		return d.xaiCall(ctx, method, map[string]any{"path": body.Path})
	}
}

// ── 文件系统（x.ai/fs/write_file、delete_file）────────────────────────

// handleFSWriteFile — POST /api/extensions/grok/fs/write-file {path, content, createDirs?}
// → x.ai/fs/write_file {sessionId?, path, content, createDirs?}（camelCase；
// createDirs 缺省 true）。
func (d *Driver) handleFSWriteFile(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Path       string `json:"path"`
		Content    string `json:"content"`
		CreateDirs *bool  `json:"createDirs,omitempty"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.Path == "" {
		return nil, badRequest("需要 path")
	}
	params := map[string]any{"path": body.Path, "content": body.Content}
	if body.CreateDirs != nil {
		params["createDirs"] = *body.CreateDirs
	}
	return d.xaiCall(ctx, "x.ai/fs/write_file", params)
}
