package server

import (
	"net/http"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// handleFSList — {path, depth?, includeHidden?, limit?, ...}（camelCase；
// path 必填，其余键原样透传）。
func (s *Server) handleFSList(w http.ResponseWriter, r *http.Request) {
	var body map[string]any
	if !readBody(w, r, &body) {
		return
	}
	if body == nil {
		body = map[string]any{}
	}
	if path, _ := body["path"].(string); path == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 path"})
		return
	}
	s.xaiCall(w, r, "x.ai/fs/list", body)
}

// handleFSReadFile — {path, maxBytes?, ...}（path 必填，其余键原样透传）。
func (s *Server) handleFSReadFile(w http.ResponseWriter, r *http.Request) {
	var body map[string]any
	if !readBody(w, r, &body) {
		return
	}
	if body == nil {
		body = map[string]any{}
	}
	if path, _ := body["path"].(string); path == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 path"})
		return
	}
	s.xaiCall(w, r, "x.ai/fs/read_file", body)
}

func (s *Server) handleFSExists(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Path string `json:"path"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.Path == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 path"})
		return
	}
	s.xaiCall(w, r, "x.ai/fs/exists", map[string]any{"path": body.Path})
}

// ── 文件系统（x.ai/fs/write_file、delete_file）────────────────────────

// handleFSWriteFile — POST /api/extensions/grok/fs/write-file {path, content, createDirs?}
// → x.ai/fs/write_file {sessionId?, path, content, createDirs?}（camelCase；
// createDirs 缺省 true）。
func (s *Server) handleFSWriteFile(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Path       string `json:"path"`
		Content    string `json:"content"`
		CreateDirs *bool  `json:"createDirs,omitempty"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.Path == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 path"})
		return
	}
	params := map[string]any{"path": body.Path, "content": body.Content}
	if body.CreateDirs != nil {
		params["createDirs"] = *body.CreateDirs
	}
	s.xaiCall(w, r, "x.ai/fs/write_file", params)
}

// handleFSDeleteFile — POST /api/extensions/grok/fs/delete-file {path} →
// x.ai/fs/delete_file {sessionId?, path}（path 必填）。
func (s *Server) handleFSDeleteFile(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Path string `json:"path"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.Path == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 path"})
		return
	}
	s.xaiCall(w, r, "x.ai/fs/delete_file", map[string]any{"path": body.Path})
}

// registerExtFSRoutes 注册本域路由（路由与实现同址）。
func (s *Server) registerExtFSRoutes(mux extensionRoutes) {
	mux.HandleFunc("POST "+capri.GrokFSListPath, capri.GrokFs, s.handleFSList)
	mux.HandleFunc("POST "+capri.GrokFSReadFilePath, capri.GrokFs, s.handleFSReadFile)
	mux.HandleFunc("POST "+capri.GrokFSExistsPath, capri.GrokFs, s.handleFSExists)

	mux.HandleFunc("POST "+capri.GrokFSWriteFilePath, capri.GrokFsManage, s.handleFSWriteFile)
	mux.HandleFunc("POST "+capri.GrokFSDeleteFilePath, capri.GrokFsManage, s.handleFSDeleteFile)

}
