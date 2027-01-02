package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/AgentsHarness/capri-host/internal/config"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type Server struct {
	cfg       config.Config
	runtimeMu sync.Mutex // order runtime saves and their in-memory application
	bridge    coreAPI
	handler   http.Handler
	http      *http.Server
	// promptFn runs a turn when injected (tests only; signature unchanged).
	// When nil, handlePrompt uses bridge.PromptWithOpts — the default path —
	// so the optional messageId/meta fields ride the session/prompt params.
	// The handler runs it detached from the client connection so a browser
	// crash mid-turn does not cancel the turn (the agent keeps running).
	promptFn func(ctx context.Context, sessionID string, blocks []capri.ContentBlock) (string, error)

	// hubCtl is the live hub client, injected by main after New (see
	// SetHubController). nil in local mode and in every test that does not
	// care about hub state.
	hubMu  sync.Mutex
	hubCtl HubController

	// authLimiter throttles failed inbound token attempts by client IP.
	// Successful requests clear the bucket; this is not a request quota.
	authLimiter *authAttemptLimiter

	// idem 是带 Idempotency-Key 的 relay 写请求的 at-most-once 存储，
	// 跨 host 重启由 ~/.capri-host/relay-idempotency.jsonl 恢复。
	idem *idemStore

	countsMu sync.Mutex
	counts   map[routeResult]requestCounts

	// quitFn triggers the same orderly shutdown a SIGINT would, so a
	// supervisor process can stop this host without hard-killing it and
	// orphaning a child process. nil in tests and in any embedder that does
	// not care (see SetQuitFunc).
	quitFn func()

	// The idle check and refusal of new work must happen together.
	work     sync.RWMutex
	updating bool

	agyQuota     agyQuotaCache
	magpieQuotas magpieQuotaCache
}

func New(cfg config.Config, bridge coreAPI) *Server {
	s := &Server{
		cfg:         cfg,
		bridge:      bridge,
		authLimiter: newAuthAttemptLimiter(),
		idem:        newIdemStore(cfg.HostID, cfg.IdemFile),
	}
	s.handler = s.routes()
	s.http = &http.Server{
		Addr:              net.JoinHostPort(bindAddrOf(cfg), strconv.Itoa(cfg.Port)),
		Handler:           s.handler,
		ReadHeaderTimeout: 10 * time.Second,
	}
	return s
}

// bindAddrOf resolves the listen address for a Config, treating an unset
// BindAddr (hand-built Config in tests) as the config default.
func bindAddrOf(cfg config.Config) string {
	if strings.TrimSpace(cfg.BindAddr) == "" {
		return config.DefaultBindAddr
	}
	return cfg.BindAddr
}

// Handler 暴露完整的本地 API 处理链（CORS + token 鉴权 + 路由）。hub
// 中继模式用它做进程内直调（见 hub.Config.Local），不再绕道本机
// TCP 回环——同一条鉴权管线，少一个端口依赖。
func (s *Server) Handler() http.Handler { return s.handler }

func (s *Server) ListenAndServe() error {
	addr := net.JoinHostPort(bindAddrOf(s.cfg), strconv.Itoa(s.cfg.Port))
	log.Printf("[Capri-host] listening on http://%s", addr)
	if !s.cfg.BindIsLoopback() {
		log.Printf("[Capri-host] BIND=%s 非回环：同网段设备可直接访问本机 API", s.cfg.BindAddr)
	}
	log.Printf("[Capri-host] hostId=%s name=%q", s.cfg.HostID, s.cfg.HostName)
	log.Printf("[Capri-host] mode=agent-only (no client fs/terminal)")
	return s.http.ListenAndServe()
}

func (s *Server) Shutdown(ctx context.Context) error {
	defer s.flushRequestCounts(log.Default())
	s.idem.close()
	return s.http.Shutdown(ctx)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// Prompts carry inline base64 images. Use the same ceiling before and after
// idempotency buffering, including when the client sends no key.
const maxRequestBody = 32 << 20

func writeRequestTooLarge(w http.ResponseWriter) {
	idemWriteError(w, http.StatusRequestEntityTooLarge, idemCodeRequestTooLarge,
		fmt.Sprintf("请求体过大（上限 %d MiB）", maxRequestBody>>20))
}

func readJSON(r *http.Request, dst any) error {
	return readJSONLimit(r, dst, 5<<20)
}

func readJSONLimit(r *http.Request, dst any, limit int) error {
	defer r.Body.Close()
	var body []byte
	if cached, ok := r.Body.(*bufferedBody); ok {
		body = cached.Next(limit + 1)
	} else {
		var err error
		body, err = io.ReadAll(io.LimitReader(r.Body, int64(limit)+1))
		if err != nil {
			return err
		}
	}
	if len(body) > limit {
		return &http.MaxBytesError{Limit: int64(limit)}
	}
	if len(body) == 0 {
		return nil
	}
	return json.Unmarshal(body, dst)
}

func (s *Server) handleSSE(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	// 防御性：告知前置代理（nginx 等）不要缓冲流式响应——SSE 一旦被
	// 缓冲，回合事件会成批到达，前端实时性受损（有时还会撑爆代理缓冲）。
	w.Header().Set("X-Accel-Buffering", "no-buffering")

	// Subscribe first so events arriving while hello is written are queued.
	ch, unsub := s.bridge.Subscribe()
	defer unsub()

	// 与启动探测 /api/hosts 共用进程标识，客户端据此区分重启和普通 SSE 重连。
	hello := struct {
		capri.HostHello
		InstanceID string `json:"instanceId"`
	}{HostHello: s.deviceSnapshot().Hello(), InstanceID: hostInstanceID}
	data, err := json.Marshal(hello)
	if err != nil {
		http.Error(w, "invalid device snapshot", http.StatusInternalServerError)
		return
	}
	rc := http.NewResponseController(w)
	if !writeSSEFrame(w, flusher, rc, data) {
		return // client gone before the hello even landed
	}

	// Per-frame write deadline (rc above). writeSSEFrame only detects a
	// client that ERRORS; a half-open client (dead laptop, dropped Wi-Fi,
	// no RST) never errors — the write just blocks on a full TCP window
	// forever, and with it this handler, its subscription and its
	// 512-event channel. Requests have no default write timeout here, so
	// the deadline must be set explicitly; each frame refreshes it.

	ticker := time.NewTicker(25 * time.Second)
	defer ticker.Stop()

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !writeSSEFrame(w, flusher, rc, nil) {
				return
			}
		case ev, ok := <-ch:
			if !ok {
				return
			}
			// 复制后附加 hostId：本地 SSE 事件需带 hostId 供前端按
			// (hostId, seq) 与 hub 中继推回的同源事件去重（双连接时
			// 本地 SSE 与 /ws/fe 各来一份）。不改 bridge 共享 map ——
			// hub-client 与 SSE 订阅同一事件，改 map 会污染上传路径。
			out := make(map[string]any, len(ev)+1)
			for k, v := range ev {
				out[k] = v
			}
			out["hostId"] = hello.HostID
			b, err := json.Marshal(out)
			if err != nil {
				continue
			}
			if !writeSSEFrame(w, flusher, rc, b) {
				return
			}
		}
	}
}

// sseWriteTimeout bounds a single SSE frame write. Long enough that a
// briefly stalled mobile link is not dropped mid-turn, short enough that a
// dead peer cannot pin the handler (and its bridge subscription) forever.
const sseWriteTimeout = 30 * time.Second

// writeSSEFrame writes one SSE frame and flushes. Returns false when the
// client went away (write failed, flush failed, or the write blocked past
// sseWriteTimeout), so the SSE handler can return and unsubscribe
// immediately instead of blocking forever on a dead reader (TCP window
// full / RST) — a stuck handler would leak the subscription and its
// buffered channel for as long as the socket lingers.
func writeSSEFrame(w http.ResponseWriter, flusher http.Flusher, rc *http.ResponseController, data []byte) bool {
	if rc != nil {
		// Not all ResponseWriters support deadlines (middleware wrappers,
		// httptest); ignore ErrNotSupported and write without one.
		_ = rc.SetWriteDeadline(time.Now().Add(sseWriteTimeout))
	}
	if data == nil {
		if _, err := io.WriteString(w, ": ping\n\n"); err != nil {
			return false
		}
	} else {
		// Write the marshalled event directly to net/http's buffered writer.
		if _, err := io.WriteString(w, "data: "); err != nil {
			return false
		}
		if _, err := w.Write(data); err != nil {
			return false
		}
		if _, err := io.WriteString(w, "\n\n"); err != nil {
			return false
		}
	}
	flusher.Flush()
	return true
}

// readBody 解码请求体；失败时写出 400 并返回 false。
func readBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	if err := readJSON(r, dst); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": err.Error()})
		return false
	}
	return true
}
