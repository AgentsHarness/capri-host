package server

import (
	"context"
	"net/http"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// ── 单会话聚合统计（composer 状态条数据源）─────────────────────────────
//
// POST /api/session-stats {cwd, sessionId} → 该会话的聚合统计：轮数 /
// 步数 / LLM 总耗时 / 工具总耗时 / 首 token 平均延迟 / 吞吐 / 缓存命中率 /
// 输入输出 token（host 侧扫描 updates.jsonl 聚合，见 bridge_ext_stats.go）。
// cwd + sessionId 必填；会话无历史时返回全零统计（ok:true）。

func (s *Server) handleSessionStats(w http.ResponseWriter, r *http.Request) {
	var body capri.Target
	if !readBody(w, r, &body) {
		return
	}
	if body.SessionID == "" || body.Cwd == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "sessionId 与 cwd 必填"})
		return
	}
	stats, err := s.bridge.SessionStats(r.Context(), body.Cwd, body.SessionID)
	if err != nil {
		if writeProtocolError(w, err) {
			return
		}
		writeJSON(w, 500, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "stats": stats})
}

// registerStatsRoutes 注册本域路由（路由与实现同址）。
func (s *Server) registerStatsRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST "+capri.DetailsPath, sessionRead("session/info", s.bridge.SessionDetails))
	mux.HandleFunc("POST "+capri.UsagePath, sessionRead("session/usage", s.bridge.SessionUsage))
	mux.HandleFunc("POST "+capri.StatsPath, s.handleSessionStats)
}

func sessionRead(name string, read func(context.Context, string) (any, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var body capri.Target
		if !readBody(w, r, &body) || !requireTarget(w, body.SessionID) {
			return
		}
		result, err := read(r.Context(), body.SessionID)
		if err != nil {
			writeAgentError(w, name, err)
			return
		}
		writeJSON(w, 200, map[string]any{"ok": true, "result": result})
	}
}
