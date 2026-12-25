package server

import (
	"crypto/rand"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/catalog"
	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/config"
)

// A config POST only updates the file. Clients wait for another process to
// report its own runtime capabilities before showing a restart as complete.
var hostInstanceID = rand.Text()

type runtimeConfigUpdate struct {
	PiSessionsDir       *string `json:"pi_sessions_dir"`
	PiApprovalExtension *string `json:"pi_approval_extension"`
}

func (u runtimeConfigUpdate) apply(f *config.File) error {
	for _, field := range []struct {
		name        string
		input, dest *string
	}{
		{"pi_sessions_dir", u.PiSessionsDir, &f.PiSessionsDir},
		{"pi_approval_extension", u.PiApprovalExtension, &f.PiApprovalExtension},
	} {
		if field.input == nil {
			continue
		}
		value := strings.TrimSpace(*field.input)
		if value != "" && value != *field.dest {
			switch field.name {
			case "pi_sessions_dir":
				info, err := os.Stat(value)
				if !filepath.IsAbs(value) || err != nil || !info.IsDir() {
					return errors.New("pi_sessions_dir 需要 Host 上已存在的绝对目录路径")
				}
			case "pi_approval_extension":
				if !regularFile(value) {
					return errors.New("pi_approval_extension 需要 Host 上已存在的扩展文件绝对路径")
				}

			}
		}
		*field.dest = value
	}
	return nil
}

func regularFile(path string) bool {
	if !filepath.IsAbs(path) {
		return false
	}
	info, err := os.Stat(path)
	return err == nil && info.Mode().IsRegular()
}

// Resolve only the distributed file relative to the running executable. In
// particular, never take an extension from the current workspace or PATH.
func bundledPiApproval(executable string) string {
	dir := filepath.Dir(executable)
	if filepath.Base(dir) == "MacOS" && filepath.Base(filepath.Dir(dir)) == "Contents" {
		dir = filepath.Join(filepath.Dir(dir), "Resources")
	}
	path := filepath.Join(dir, "pi-approval.ts")
	if regularFile(path) {
		return path
	}
	return ""
}

func (s *Server) handleDetectRuntime(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Target     string `json:"target"`
		Configured bool   `json:"configured"`
	}
	if err := readJSON(r, &request); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "无效的探测请求"})
		return
	}
	var path string
	var known bool
	switch {
	case request.Configured:
		path, known = catalog.Configured(request.Target, s.cfg)
	case request.Target == "pi_approval_extension":
		known = true
		if exe, err := os.Executable(); err == nil {
			path = bundledPiApproval(exe)
		}
		if path == "" {
			writeJSON(w, http.StatusOK, map[string]any{"ok": false, "error": "未找到随包的 pi-approval.ts，请填写可信扩展文件的绝对路径"})
			return
		}
	default:
		if request.Target == "agy" || request.Target == "codex" || request.Target == "dsh" || request.Target == "opencode" || request.Target == "pi" || request.Target == "grok" {
			stdio.RefreshPath(r.Context())
		}
		path, known = catalog.Detect(request.Target)
	}
	if !known {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "不支持的探测目标"})
		return
	}
	if path == "" {
		writeJSON(w, http.StatusOK, map[string]any{"ok": false, "error": "未找到可执行的 " + request.Target + "，请先安装或填写绝对路径"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "path": path})
}
