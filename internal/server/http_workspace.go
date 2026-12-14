package server

import (
	"context"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

type workspaceRequest struct {
	SessionID string `json:"sessionId"`
	Cwd       string `json:"cwd"`
	Query     string `json:"query"`
	Limit     int    `json:"limit"`
	Path      string `json:"path"`
	Staged    bool   `json:"staged"`
}

type workspaceQuery func(context.Context, *os.Root, workspaceRequest) (any, error)

func (s *Server) registerWorkspaceRoutes(mux *http.ServeMux) {
	slots := make(chan struct{}, 4)
	register := func(pattern string, timeout time.Duration, query workspaceQuery) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			var body workspaceRequest
			r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
			if !readBody(w, r, &body) {
				return
			}
			select {
			case slots <- struct{}{}:
				defer func() { <-slots }()
			default:
				writeJSON(w, http.StatusTooManyRequests, map[string]any{"ok": false, "error": "工作区查询繁忙，请稍后重试"})
				return
			}
			root, err := s.openWorkspace(body)
			if err != nil {
				writeProtocolError(w, err)
				return
			}
			defer root.Close()
			ctx, cancel := context.WithTimeout(r.Context(), timeout)
			defer cancel()
			result, err := query(ctx, root, body)
			if err != nil {
				if !writeProtocolError(w, err) {
					writeJSON(w, 500, map[string]any{"ok": false, "error": err.Error()})
				}
				return
			}
			writeJSON(w, 200, map[string]any{"ok": true, "result": result})
		})
	}
	register("POST /api/workspace/search", 1500*time.Millisecond, searchWorkspace)
	register("POST /api/workspace/git/status", 4*time.Second, workspaceGitStatus)
	register("POST /api/workspace/git/diff", 4*time.Second, workspaceGitDiff)
}

func (s *Server) openWorkspace(body workspaceRequest) (*os.Root, error) {
	// Before the first prompt the only workspace is the directory explicitly
	// selected in the picker. Never default to HOME or the host process cwd.
	cwd := body.Cwd
	if !filepath.IsAbs(cwd) || filepath.Clean(cwd) != cwd {
		return nil, protocol.ErrInvalid
	}
	if body.SessionID != "" {
		state := s.bridge.SessionStateOf(body.SessionID)
		if state == nil || state.Cwd == "" || filepath.Clean(state.Cwd) != cwd {
			return nil, protocol.ErrNotFound
		}
	}
	dir, err := filepath.EvalSymlinks(cwd)
	if err != nil {
		return nil, protocol.ErrNotFound
	}
	if filepath.Dir(dir) == dir || hasGitMetadata(filepath.ToSlash(dir)) {
		return nil, protocol.ErrInvalid
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, protocol.ErrNotFound
	}
	return root, nil
}

func hasGitMetadata(name string) bool {
	for part := range strings.SplitSeq(name, "/") {
		if strings.EqualFold(part, ".git") {
			return true
		}
	}
	return false
}

// Wire paths are always slash-separated and relative to the selected cwd.
func workspacePath(name string) bool {
	return name != "." && fs.ValidPath(name) && !strings.ContainsAny(name, "\\:\x00\r\n") &&
		filepath.IsLocal(filepath.FromSlash(name)) && !hasGitMetadata(name)
}
