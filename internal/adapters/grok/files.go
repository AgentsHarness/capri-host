package grok

import (
	"context"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// handleFSList — {path, depth?, includeHidden?, limit?, ...}（camelCase；
// path 必填，其余键原样透传）。
func (d *Driver) handleFSList(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body map[string]any
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body == nil {
		body = map[string]any{}
	}
	if path, _ := body["path"].(string); path == "" {
		return nil, badRequest("需要 path")
	}
	return d.xaiCall(ctx, "x.ai/fs/list", body)
}

// handleFSReadFile — {path, maxBytes?, ...}（path 必填，其余键原样透传）。
func (d *Driver) handleFSReadFile(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body map[string]any
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body == nil {
		body = map[string]any{}
	}
	if path, _ := body["path"].(string); path == "" {
		return nil, badRequest("需要 path")
	}
	return d.xaiCall(ctx, "x.ai/fs/read_file", body)
}

func (d *Driver) handleFSExists(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Path string `json:"path"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.Path == "" {
		return nil, badRequest("需要 path")
	}
	return d.xaiCall(ctx, "x.ai/fs/exists", map[string]any{"path": body.Path})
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

// handleFSDeleteFile — POST /api/extensions/grok/fs/delete-file {path} →
// x.ai/fs/delete_file {sessionId?, path}（path 必填）。
func (d *Driver) handleFSDeleteFile(ctx context.Context, req protocol.ExtensionRequest) (map[string]any, error) {
	var body struct {
		Path string `json:"path"`
	}
	if err := req.Decode(&body); err != nil {
		return nil, err
	}
	if body.Path == "" {
		return nil, badRequest("需要 path")
	}
	return d.xaiCall(ctx, "x.ai/fs/delete_file", map[string]any{"path": body.Path})
}
