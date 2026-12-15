package server

import (
	"net/http"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type sessionRouter interface{ ManagedSession(string) bool }

func (s *Server) managed(id string) bool {
	router, ok := s.bridge.(sessionRouter)
	return ok && router.ManagedSession(id)
}

type extensionRoutes struct {
	mux    *http.ServeMux
	server *Server
}

func (routes extensionRoutes) HandleFunc(pattern, key string, next http.HandlerFunc) {
	s := routes.server
	guarded := func(w http.ResponseWriter, r *http.Request) {
		if (key == capri.GrokGitManage || key == capri.GrokFsManage) && !s.workspaceWriteAllowed(w, false) {
			return
		}
		if s.grok == nil {
			writeProtocolError(w, protocol.ErrUnsupported)
			return
		}
		if err := s.checkExtension(w, r, key); err != nil {
			writeProtocolError(w, err)
			return
		}
		next(w, r)
	}
	routes.mux.HandleFunc(pattern, guarded)
}

// routes 装配完整处理链：核心 API → 模型/goal/统计/用量 → 扩展域（每个
// register*Routes 与其 handler 同文件，路由与实现同址）→ 嵌入前端兜底。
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
	return s.withHostGuard(s.withCORS(withAuth(s.withIdempotency(s.withRequestLog(mux)), s.cfg.AccessToken, s.authLimiter)))
}

func (s *Server) routeMux() *http.ServeMux {
	mux := http.NewServeMux()
	s.registerCoreRoutes(mux)
	s.registerBranchRoutes(mux)
	s.registerQueueRoutes(mux)
	s.registerGoalRoutes(mux)
	s.registerSessionExtensions(mux)
	s.registerWorkspaceRoutes(mux)
	s.registerGitRoutes(mux)
	mux.HandleFunc("POST "+capri.CommandsPath, s.handleSessionCommands)
	s.registerStatsRoutes(mux)
	s.registerUsageRoutes(mux)
	grok := extensionRoutes{mux: mux, server: s}
	s.registerGrokRoutes(grok)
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
	mux.HandleFunc("POST "+capri.RuntimeModelsPath, s.handleRuntimeModels)
	mux.HandleFunc("GET "+capri.RuntimesPath, func(w http.ResponseWriter, r *http.Request) {
		status := s.bridge.Snapshot()
		writeJSON(w, 200, map[string]any{"capabilityVersion": capri.CapabilityVersion, "workspace": s.workspaceCapabilities(), "runtimes": status.Runtimes, "defaultRuntimeId": status.DefaultRuntimeID})
	})
	// Hub link: read the pairing/connection state, and pair at runtime with
	// a code read off the hub. See http_hub.go.
	mux.HandleFunc("GET /api/hub/state", s.handleHubState)
	mux.HandleFunc("POST /api/hub/pair", s.handleHubPair)
	// Use a hub this host has already paired with, no code needed.
	mux.HandleFunc("POST /api/hub/reuse", s.handleHubReuse)
	// Disconnect from the hub, switching back to local mode.
	mux.HandleFunc("POST /api/hub/disconnect", s.handleHubDisconnect)
	// Host identity: the display name lives in the bridge and the hub
	// registry, so only this process can change it. See http_hub.go.
	mux.HandleFunc("POST /api/host/rename", s.handleHostRename)
	// Host configuration read and update.
	mux.HandleFunc("GET /api/host/performance", s.handleHostPerformance)
	mux.HandleFunc("GET "+capri.HostConfigPath, s.handleGetHostConfig)
	mux.HandleFunc("POST "+capri.HostConfigPath, s.handlePostHostConfig)
	mux.HandleFunc("POST "+capri.DetectRuntimePath, s.handleDetectRuntime)
	// Graceful stop, for the supervisor process that spawned this host.
	mux.HandleFunc("POST /api/host/quit", s.handleHostQuit)
	mux.HandleFunc("GET /api/probe", s.handleProbe)
	mux.HandleFunc("POST "+capri.PromptPath, s.handlePrompt)
	mux.HandleFunc("POST "+capri.CancelPath, s.handleCancel)
	mux.HandleFunc("POST "+capri.RespondPath, s.handleClientResponse)
	mux.HandleFunc("POST "+capri.CreatePath, s.handleSession)
	mux.HandleFunc("POST "+capri.LoadPath, s.handleSessionLoad)
	mux.HandleFunc("POST "+capri.SetModelPath, s.handleSetModel)
	mux.HandleFunc("POST "+capri.ListPath, s.handleListSessions)
	mux.HandleFunc("POST "+capri.StatePath, s.handleSessionState)
	mux.HandleFunc("POST "+capri.UpdatesPath, s.handleSessionUpdates)
	mux.HandleFunc("POST "+capri.SubagentCancelPath, s.handleSubagentCancel)
	mux.HandleFunc("POST "+capri.SubagentMessagePath, s.handleSubagentMessage)
	mux.HandleFunc("POST "+capri.TaskKillPath, s.handleTaskKill)
	mux.HandleFunc("POST "+capri.TaskOutputPath, s.handleTaskOutput)
	mux.HandleFunc("POST "+capri.TerminalBackgroundPath, s.handleTerminalBackground)
	mux.HandleFunc("POST "+capri.ActivityPath, s.handleActivity)
	mux.HandleFunc("POST "+capri.GitInfoPath, s.handleGitInfo)
	mux.HandleFunc("POST "+capri.RenamePath, s.handleSessionRename)
	mux.HandleFunc("POST "+capri.InfoPath, s.handleSessionInfo)
	mux.HandleFunc("POST "+capri.DeletePath, s.handleSessionDelete)
	mux.HandleFunc("POST /api/shell", s.handleShell)
	mux.HandleFunc("GET /api/hosts", s.handleHosts)
	mux.HandleFunc("POST "+capri.ResumePath, s.handleSessionResume)
	mux.HandleFunc("POST "+capri.ClosePath, s.handleSessionClose)
	mux.HandleFunc("POST "+capri.WorkspacesPath, s.handleSessionSummariesWorkspaceList)
	mux.HandleFunc("POST "+capri.RecentPath, s.handleSessionSummariesWorkspaceListRecent)
}

func (s *Server) registerGrokRoutes(mux extensionRoutes) {
	s.registerModelRoutes(mux)
	s.registerExtSessionRoutes(mux)
	s.registerExtGitRoutes(mux)
	s.registerExtMCPRoutes(mux)
	s.registerExtEcosystemRoutes(mux)
	s.registerExtFSRoutes(mux)
	s.registerAgentRoutes(mux)
	mux.HandleFunc("POST "+capri.GrokRestartPath, capri.GrokRestart, s.handleAgentRestart)
	mux.HandleFunc("POST "+capri.GrokPlanPath, capri.GrokPlan, s.handleSessionPlan)
	mux.HandleFunc("POST "+capri.GrokModeSetPath, capri.GrokMode, s.handleSetMode)
	mux.HandleFunc("POST "+capri.GrokSchedulerDeletePath, capri.GrokScheduler, s.handleSchedulerDelete)
	mux.HandleFunc("POST "+capri.GrokBillingPath, capri.GrokBilling, s.handleBilling)
	mux.HandleFunc("POST "+capri.GrokModeTogglePlanPath, capri.GrokMode, s.handleTogglePlanMode)
	mux.HandleFunc("POST "+capri.GrokModeResetPath, capri.GrokMode, s.handlePermissionsReset)
	mux.HandleFunc("GET "+capri.GrokMCPListPath, capri.GrokMcp, s.handleMCPList)
	mux.HandleFunc("POST "+capri.GrokMCPTogglePath, capri.GrokMcpManage, s.handleMCPToggle)
	mux.HandleFunc("POST "+capri.GrokMCPAddPath, capri.GrokMcpManage, s.handleMCPAdd)
	mux.HandleFunc("POST "+capri.GrokMCPRemovePath, capri.GrokMcpManage, s.handleMCPRemove)
	mux.HandleFunc("POST "+capri.GrokMCPAuthTriggerPath, capri.GrokMcpAuth, s.handleMCPAuthTrigger)
	mux.HandleFunc("GET "+capri.GrokPluginsPath, capri.GrokPlugins, s.handleExtensions)
	mux.HandleFunc("GET "+capri.GrokSettingsPath, capri.GrokSettings, s.handleSettings)
	mux.HandleFunc("POST "+capri.GrokSettingsPath, capri.GrokSettingsManage, s.handleSettingsUpdate)
}
