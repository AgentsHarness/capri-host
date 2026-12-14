package server

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type sessionRouter interface{ ManagedSession(string) bool }

func (s *Server) managed(id string) bool {
	router, ok := s.bridge.(sessionRouter)
	return ok && router.ManagedSession(id)
}

// Apply the same availability and session ownership checks to every
// extension, including direct calls that bypass the generic XaiCall path.
type extensionRoutes struct {
	mux    *http.ServeMux
	server *Server
}

func (routes extensionRoutes) HandleFunc(pattern string, next http.HandlerFunc) {
	s := routes.server
	routes.mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/git/") || strings.HasPrefix(r.URL.Path, "/api/fs/") {
			switch r.URL.Path {
			case "/api/fs/list", "/api/fs/read-file", "/api/fs/exists",
				"/api/git/status", "/api/git/diffs", "/api/git/files", "/api/git/branches",
				"/api/git/current-commit", "/api/git/repo-root", "/api/git/worktree/list",
				"/api/git/worktree/show", "/api/git/worktree/db/stats", "/api/git/worktree/db/path":
			default:
				if !s.workspaceWriteAllowed(w, false) {
					return
				}
			}
		}
		if s.grok == nil {
			writeProtocolError(w, protocol.ErrUnsupported)
			return
		}
		if router, ok := s.bridge.(sessionRouter); ok && r.Method == http.MethodPost {
			body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 5<<20))
			r.Body.Close()
			if err != nil {
				writeProtocolError(w, protocol.ErrInvalid)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			var target struct {
				ID       string `json:"sessionId"`
				LegacyID string `json:"session_id"`
				Cwd      string `json:"cwd"`
			}
			_ = json.Unmarshal(body, &target)
			for _, id := range []string{target.ID, target.LegacyID} {
				if id != "" && router.ManagedSession(id) {
					writeProtocolError(w, protocol.ErrUnsupported)
					return
				}
				switch r.URL.Path {
				case "/api/hooks/list", "/api/hooks/action", "/api/workflows/list", "/api/commands-list":
					if id != "" && !matchesCwd(s.bridge.SessionStateOf(id), target.Cwd) {
						writeProtocolError(w, protocol.ErrNotFound)
						return
					}
				}
				if id != "" && target.Cwd != "" && strings.HasPrefix(r.URL.Path, "/api/git/") {
					root, err := s.openWorkspace(workspaceRequest{SessionID: id, Cwd: target.Cwd})
					if err != nil {
						writeProtocolError(w, err)
						return
					}
					root.Close()
				}
			}
		}
		next(w, r)
	})
}

// routes 装配完整处理链：核心 API → 模型/goal/统计/用量 → 扩展域（每个
// register*Routes 与其 handler 同文件，路由与实现同址）→ 嵌入前端兜底。
// CORS for Vite dev. withAuth sits INSIDE withCORS so preflight OPTIONS
// (which never carries Authorization) is answered by CORS without tripping
// the token gate.
func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	s.registerCoreRoutes(mux)
	s.registerBranchRoutes(mux)
	s.registerExtQueueRoutes(mux)
	s.registerWorkspaceRoutes(mux)
	s.registerGitRoutes(mux)
	mux.HandleFunc("POST "+capri.CommandsPath, s.handleSessionCommands)
	s.registerExtRoutes(mux)
	s.registerStatsRoutes(mux)
	s.registerUsageRoutes(mux)
	s.registerGrokRoutes(extensionRoutes{mux: mux, server: s})
	s.registerLocalFSRoutes(mux)
	// 嵌入的 capri-fe SPA（web/dist）：兜底 GET 路由，静态文件 +
	// 非 API 路径回退 index.html（实现见 web.go）
	mux.HandleFunc("GET /", s.handleWeb)
	// Host guard 在最外层：DNS rebinding 页面的请求 Host 是攻击者域名，
	// 必须在 CORS / 鉴权 / 路由之前拒绝，否则同源请求可以不带 Origin。
	// withIdempotency 在 withAuth 内侧：只有认证通过的请求才进入幂等表，
	// 免得未授权请求用 key 污染 store。直连和中继按实际执行次数统计，
	// 幂等回放和并发等待不会重复计数。
	return s.withHostGuard(s.withCORS(withAuth(s.withIdempotency(s.withRequestLog(mux)), s.cfg.AccessToken, s.authLimiter)))
}

// registerCoreRoutes 注册核心 API（回合、会话、权限、任务、终端外的主链路）。
func (s *Server) registerCoreRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET "+capri.EventsPath, s.handleSSE)
	mux.HandleFunc("GET "+capri.StatusPath, s.handleStatus)
	mux.HandleFunc("POST "+capri.RuntimeModelsPath, s.handleRuntimeModels)
	mux.HandleFunc("GET "+capri.RuntimesPath, func(w http.ResponseWriter, r *http.Request) {
		status := s.bridge.Snapshot()
		writeJSON(w, 200, map[string]any{"workspace": s.workspaceCapabilities(), "runtimes": status.Runtimes, "defaultRuntimeId": status.DefaultRuntimeID})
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
	mux.HandleFunc("GET /api/host/config", s.handleGetHostConfig)
	mux.HandleFunc("POST /api/host/config", s.handlePostHostConfig)
	mux.HandleFunc("POST /api/host/detect-grok", s.handleDetectGrok)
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
	mux.HandleFunc("POST /api/subagent-cancel", s.handleSubagentCancel)
	mux.HandleFunc("POST /api/subagent/message", s.handleSubagentMessage)
	mux.HandleFunc("POST /api/task-kill", s.handleTaskKill)
	mux.HandleFunc("POST /api/task-output", s.handleTaskOutput)
	mux.HandleFunc("POST /api/terminal/background", s.handleTerminalBackground)
	mux.HandleFunc("POST "+capri.ActivityPath, s.handleActivity)
	mux.HandleFunc("POST /api/session-running-tasks", s.handleSessionRunningTasks)
	mux.HandleFunc("POST "+capri.GitInfoPath, s.handleGitInfo)
	mux.HandleFunc("POST "+capri.RenamePath, s.handleSessionRename)
	mux.HandleFunc("POST "+capri.InfoPath, s.handleSessionInfo)
	mux.HandleFunc("POST /api/session-plan", s.handleSessionPlan)
	mux.HandleFunc("POST "+capri.DeletePath, s.handleSessionDelete)
	mux.HandleFunc("POST /api/shell", s.handleShell)
	mux.HandleFunc("GET /api/hosts", s.handleHosts)
	mux.HandleFunc("POST "+capri.ResumePath, s.handleSessionResume)
	mux.HandleFunc("POST "+capri.ClosePath, s.handleSessionClose)
	mux.HandleFunc("POST "+capri.WorkspacesPath, s.handleSessionSummariesWorkspaceList)
	mux.HandleFunc("POST "+capri.RecentPath, s.handleSessionSummariesWorkspaceListRecent)
	mux.HandleFunc("POST "+capri.QueuePath, s.handleQueueStatus)
}

func (s *Server) registerGrokRoutes(mux extensionRoutes) {
	s.registerModelRoutes(mux)
	s.registerGoalRoutes(mux)
	s.registerExtSessionRoutes(mux)
	s.registerExtGitRoutes(mux)
	s.registerExtMCPRoutes(mux)
	s.registerExtEcosystemRoutes(mux)
	s.registerExtFSRoutes(mux)
	s.registerAgentRoutes(mux)
	mux.HandleFunc("POST /api/agent-restart", s.handleAgentRestart)
	mux.HandleFunc("POST /api/permission-response", s.handlePermission)
	mux.HandleFunc("POST /api/set-mode", s.handleSetMode)
	mux.HandleFunc("POST /api/session/config-option", s.handleSetConfigOption)
	mux.HandleFunc("POST /api/session-fork", s.handleSessionFork)
	mux.HandleFunc("POST /api/recap", s.handleRecap)
	mux.HandleFunc("POST /api/task-list", s.handleTaskList)
	mux.HandleFunc("POST /api/compact", s.handleSessionCompact)
	mux.HandleFunc("POST /api/rewind-points", s.handleRewindPoints)
	mux.HandleFunc("POST /api/rewind-execute", s.handleRewindExecute)
	mux.HandleFunc("POST /api/scheduler-delete", s.handleSchedulerDelete)
	mux.HandleFunc("POST /api/billing", s.handleBilling)
	mux.HandleFunc("POST /api/memory-flush", s.handleMemoryFlush)
	mux.HandleFunc("POST /api/memory-rewrite", s.handleMemoryRewrite)
	mux.HandleFunc("POST /api/memory-list", s.handleMemoryList)
	mux.HandleFunc("POST /api/memory-toggle", s.handleMemoryToggle)
	mux.HandleFunc("POST /api/memory-dream", s.handleMemoryDream)
	mux.HandleFunc("POST /api/memory-forget", s.handleMemoryForget)
	mux.HandleFunc("POST /api/toggle-plan-mode", s.handleTogglePlanMode)
	mux.HandleFunc("POST /api/permissions-reset", s.handlePermissionsReset)
	mux.HandleFunc("GET /api/mcp/list", s.handleMCPList)
	mux.HandleFunc("POST /api/mcp-toggle", s.handleMCPToggle)
	mux.HandleFunc("POST /api/mcp-add", s.handleMCPAdd)
	mux.HandleFunc("POST /api/mcp-remove", s.handleMCPRemove)
	mux.HandleFunc("POST /api/mcp-auth-trigger", s.handleMCPAuthTrigger)
	mux.HandleFunc("GET /api/extensions", s.handleExtensions)
	mux.HandleFunc("GET /api/settings", s.handleSettings)
	mux.HandleFunc("POST /api/settings", s.handleSettingsUpdate)
}
