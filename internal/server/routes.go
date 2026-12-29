package server

import (
	"net/http"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// CORS for Vite dev. withAuth sits INSIDE withCORS so preflight OPTIONS
// (which never carries Authorization) is answered by CORS without tripping
// the token gate.
func (s *Server) routes() http.Handler {
	mux := s.routeMux()
	// Host guard 在最外层：DNS rebinding 页面的请求 Host 是攻击者域名，
	// 必须在 CORS / 鉴权 / 路由之前拒绝，否则同源请求可以不带 Origin。
	// withIdempotency 在 withAuth 内侧：只有认证通过的请求才进入幂等表，
	// 免得未授权请求用 key 污染 store。直连和中继按实际执行次数统计，
	// 幂等回放和并发等待不会重复计数。
	return s.withHostGuard(s.withCORS(withAuth(s.withUpdateGuard(s.withIdempotency(s.withRequestLog(mux))), s.cfg.AccessToken, s.authLimiter)))
}

func (s *Server) routeMux() *http.ServeMux {
	mux := http.NewServeMux()
	s.registerCoreRoutes(mux)
	s.registerLibraryRoutes(mux)
	s.registerBranchRoutes(mux)
	s.registerQueueRoutes(mux)
	s.registerGoalRoutes(mux)
	s.registerSessionExtensions(mux)
	s.registerWorkspaceRoutes(mux)
	s.registerGitRoutes(mux)
	mux.HandleFunc("POST "+capri.CommandsPath, s.handleSessionCommands)
	s.registerStatsRoutes(mux)
	s.registerProviderExtensions(mux)
	s.registerLocalFSRoutes(mux)
	// 嵌入的 capri-fe SPA（web/dist）：兜底 GET 路由，静态文件 +
	// 非 API 路径回退 index.html（实现见 web.go）
	mux.HandleFunc("GET /", s.handleWeb)
	return mux
}

// registerCoreRoutes 注册核心 API（回合、会话、权限、任务、终端外的主链路）。
func (s *Server) registerCoreRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET "+capri.EventsPath, s.handleSSE)
	mux.HandleFunc("GET "+capri.StatusPath, s.handleStatus)
	mux.HandleFunc("GET "+capri.OverviewPath, s.handleOverview)
	mux.HandleFunc("POST "+capri.RuntimeModelsPath, s.handleRuntimeModels)
	mux.HandleFunc("POST "+capri.RuntimeModesPath, s.handleRuntimeModes)
	mux.HandleFunc("POST "+capri.SetRuntimeModePath, s.handleSetRuntimeMode)
	mux.HandleFunc("GET "+capri.RuntimesPath, func(w http.ResponseWriter, r *http.Request) {
		if manager, ok := s.bridge.(protocol.RuntimeRefresher); ok && r.URL.Query().Get("refresh") == "1" {
			stdio.RefreshPath(r.Context())
			manager.RefreshRuntimes()
		}
		snapshot := s.deviceSnapshot()
		var installed map[string]bool
		if manager, ok := s.bridge.(protocol.RuntimeConfigurer); ok {
			installed = manager.RuntimeInstalled()
		}
		writeJSON(w, http.StatusOK, struct {
			capri.RuntimeCatalog
			Installed  map[string]bool `json:"installed,omitempty"`
			HostID     string          `json:"hostId"`
			Ready      bool            `json:"ready"`
			InstanceID string          `json:"instanceId"`
		}{Installed: installed, RuntimeCatalog: snapshot.RuntimeCatalog, HostID: snapshot.HostID, Ready: snapshot.Ready, InstanceID: hostInstanceID})
	})
	// Hub link: read the pairing/connection state, and pair at runtime with
	// a code read off the hub. See http_hub.go.
	mux.HandleFunc("GET "+capri.HubStatePath, s.handleHubState)
	mux.HandleFunc("POST "+capri.HubPairPath, s.handleHubPair)
	// Use a hub this host has already paired with, no code needed.
	mux.HandleFunc("POST "+capri.HubReusePath, s.handleHubReuse)
	// Disconnect from the hub, switching back to local mode.
	mux.HandleFunc("POST "+capri.HubDisconnectPath, s.handleHubDisconnect)
	// Host identity: the display name lives in the bridge and the hub
	// registry, so only this process can change it. See http_hub.go.
	mux.HandleFunc("POST "+capri.HostRenamePath, s.handleHostRename)
	// Host configuration read and update.
	mux.HandleFunc("GET "+capri.HostPerformancePath, s.handleHostPerformance)
	mux.HandleFunc("GET "+capri.MagpieUsagePath, s.handleMagpieUsage)
	mux.HandleFunc("GET "+capri.HostConfigPath, s.handleGetHostConfig)
	mux.HandleFunc("POST "+capri.HostConfigPath, s.handlePostHostConfig)
	mux.HandleFunc("POST "+capri.DetectRuntimePath, s.handleDetectRuntime)
	// Graceful stop, for the supervisor process that spawned this host.
	mux.HandleFunc("POST "+capri.HostQuitPath, s.handleHostQuit)
	mux.HandleFunc("GET "+capri.ProbePath, s.handleProbe)
	mux.HandleFunc("POST "+capri.PromptPath, s.handlePrompt)
	mux.HandleFunc("POST "+capri.PromptStatusPath, s.handlePromptStatus)
	mux.HandleFunc("POST "+capri.CancelPath, s.handleCancel)
	mux.HandleFunc("POST "+capri.RecoverStallPath, s.handleRecoverStall)
	mux.HandleFunc("POST "+capri.RespondPath, s.handleClientResponse)
	mux.HandleFunc("POST "+capri.CreatePath, s.handleSession)
	mux.HandleFunc("POST "+capri.SetModelPath, s.handleSetModel)
	mux.HandleFunc("POST "+capri.ListPath, s.handleListSessions)
	mux.HandleFunc("POST "+capri.StatePath, s.handleSessionState)
	mux.HandleFunc("POST "+capri.UpdatesPath, s.handleSessionUpdates)
	mux.HandleFunc("POST "+capri.SessionPlanPath, s.handleSessionPlan)
	mux.HandleFunc("POST "+capri.SubagentCancelPath, s.handleSubagentCancel)
	mux.HandleFunc("POST "+capri.SubagentMessagePath, s.handleSubagentMessage)
	mux.HandleFunc("POST "+capri.TaskKillPath, s.handleTaskKill)
	mux.HandleFunc("POST "+capri.TaskOutputPath, s.handleTaskOutput)
	mux.HandleFunc("POST "+capri.TerminalBackgroundPath, s.handleTerminalBackground)
	mux.HandleFunc("POST "+capri.ActivityPath, s.handleActivity)
	mux.HandleFunc("POST "+capri.GitInfoPath, s.handleGitInfo)
	mux.HandleFunc("POST "+capri.RenamePath, s.handleSessionRename)
	mux.HandleFunc("POST "+capri.InfoPath, s.handleSessionInfo)
	mux.HandleFunc("GET "+capri.HostsPath, s.handleHosts)
	mux.HandleFunc("POST "+capri.ResumePath, s.handleSessionResume)
	mux.HandleFunc("POST "+capri.ClosePath, s.handleSessionClose)
	mux.HandleFunc("POST "+capri.WorkspacesPath, s.handleSessionSummariesWorkspaceList)
	mux.HandleFunc("POST "+capri.RecentPath, s.handleSessionSummariesWorkspaceListRecent)
}
