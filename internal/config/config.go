package config

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// DefaultBindAddr 是默认监听地址：Capri-host 的 /api/* 能驱动 agent 进程，
// 默认只对本机开放。要局域网访问（例如手机开内嵌前端）显式设 BIND=0.0.0.0
// —— 那必须同时设 FE_TOKEN，见 CheckBindPolicy。
const DefaultBindAddr = "127.0.0.1"

type Config struct {
	Port int
	// BindAddr 是 HTTP 监听地址（BIND / HOST_BIND）。空 = DefaultBindAddr。
	BindAddr            string
	GrokBin             string
	PiBin               string
	PiSessionsDir       string
	PiApprovalExtension string
	DefaultRuntime      string
	WorkspaceReadOnly   bool
	WorkspaceOffline    bool
	CodexBin            string
	DSHBin              string
	// Hub relay mode: set HUB_URL to pair with capri-hub and serve
	// requests through it (hub is the browser-facing endpoint).
	HubURL      string
	HubPairCode string
	HostToken   string
	HostID      string
	HostName    string
	// HUB_QUIC_PIN: pin the hub's QUIC certificate by SPKI sha256
	// fingerprint (hex or base64) instead of the system CA path — the
	// self-signed-hub replacement for disabling verification. See
	// docs/DEPLOY.md for the openssl one-liner that generates it.
	HubQUICPin string
	// HUB_QUIC_HOST overrides the QUIC dial target (host or host:port).
	// Needed when the hub URL resolves to a CDN: Cloudflare (and any
	// TCP-only proxy) forwards 80/443 but silently drops UDP, so QUIC
	// times out with no reply and every host falls back to WebSocket.
	// Pointing this at the origin IP restores the QUIC path.
	HubQUICHost string
	// HubQUICDisable forces the WebSocket transport (hub_quic_disable /
	// HUB_QUIC_DISABLE=1). Needed when UDP is nominally reachable but
	// cannot hold a session: a rotating egress address or a lossy relay
	// passes the handshake and then dies, which the flapping backoff only
	// papers over after three failed cycles.
	HubQUICDisable bool
	// Inbound access token for this host's own HTTP API (/api/*, /events).
	// Set FE_TOKEN (or ACCESS_TOKEN) to require it; empty = open (local
	// trusted default, matching the pre-token behavior). Same secret
	// semantics as the hub's FE_TOKEN — deploy the same value so the
	// browser gate and the host port share one credential.
	AccessToken string
	// ResidentCap is passed to the grok bridge idle-unload supervisor.
	// 0 = use the bridge default (4). Negative = disable (RESIDENT_CAP=0).
	ResidentCap int
	// GrokProcessIdleTimeout controls the whole shared process. Zero disables it.
	GrokProcessIdleTimeout time.Duration
	// UsageLedger picks the usage ledger mode read from USAGE_LEDGER:
	// "" / "1" / "on" = default (enabled), "0" / "off" = disabled. The
	// ledger copies per-turn usage into ~/.capri-host/usage-ledger.jsonl
	// before the agent's session cleanup can delete the session directory,
	// so /usage history outlives that cleanup.
	UsageLedger string
	// IdemFile 是 relay 幂等日志（JSONL）的路径，RELAY_IDEMPOTENCY_FILE
	// 可覆盖。空值表示只用内存（测试与嵌入方）：重启后丢失幂等结果。
	IdemFile string
	// Proxy is the HTTP(S) proxy address. Empty before WithSystemProxy means
	// "use the OS network proxy if enabled".
	Proxy string
	// NoProxy is NO_PROXY: the comma-separated hosts that bypass Proxy.
	NoProxy string
	// AgentEnvVars is the agent_env object from config.json: extra environment
	// variables for the grok child. Same-name entries override the proxy
	// variables derived from Proxy/NoProxy.
	AgentEnvVars map[string]string
	// AgentProxy / HubProxy 是 Proxy 的两个用途开关：agent 子进程环境与
	// hub 中继各自独立。关闭的一方直连，互不影响。nil = 开启（与拆分前
	// 的行为一致，也让 Config{} 字面量保持「配了就两边都用」）。
	AgentProxy *bool
	HubProxy   *bool
	// proxyFromSystem 表示 Proxy 来自 macOS 系统网络设置，只给日志用。
	proxyFromSystem bool
}

// AgentProxyOn 报告 agent 子进程是否该走代理（nil 视为开启）。
func (c Config) AgentProxyOn() bool { return c.AgentProxy == nil || *c.AgentProxy }

// HubProxyOn 报告 hub 中继是否该走代理（nil 视为开启）。
func (c Config) HubProxyOn() bool { return c.HubProxy == nil || *c.HubProxy }

// AgentProxyURL 是本机拉起的 grok agent 子进程该用的代理地址（关掉时为空，
// 表示不写代理环境变量）。
func (c Config) AgentProxyURL() string {
	if !c.AgentProxyOn() {
		return ""
	}
	return strings.TrimSpace(c.Proxy)
}

// HubProxyURL 是 hub 中继该用的代理地址（关掉时为空，表示直连）。
func (c Config) HubProxyURL() string {
	if !c.HubProxyOn() {
		return ""
	}
	return strings.TrimSpace(c.Proxy)
}

func Load() Config {
	file, _ := LoadFile()
	return merge(file)
}

// merge 叠三层：内置默认 < config.json < 环境变量。环境变量仍是
// launchd / 脚本部署的最高优先级，GUI 写入的文件不会盖掉它们。
func merge(file File) Config {
	port := 8765
	if file.Port > 0 {
		port = file.Port
	}
	if v := os.Getenv("PORT"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			port = n
		}
	}
	bin := strings.TrimSpace(file.GrokBin)
	if v := os.Getenv("GROK_BIN"); v != "" {
		bin = v
	}
	return Config{
		Port:                port,
		BindAddr:            bindAddr(file.Bind),
		GrokBin:             resolveGrokBin(bin),
		PiBin:               envOr("PI_BIN", strOr(strings.TrimSpace(file.PiBin), "pi")),
		PiSessionsDir:       envOr("CAPRI_PI_SESSIONS_DIR", strings.TrimSpace(file.PiSessionsDir)),
		PiApprovalExtension: envOr("CAPRI_PI_APPROVAL_EXTENSION", strings.TrimSpace(file.PiApprovalExtension)),
		WorkspaceReadOnly:   envFlag("CAPRI_WORKSPACE_READ_ONLY", false),
		WorkspaceOffline:    envFlag("CAPRI_WORKSPACE_OFFLINE", false),
		DefaultRuntime:      envOr("CAPRI_DEFAULT_RUNTIME", strings.TrimSpace(file.DefaultRuntime)),
		CodexBin:            envOr("CAPRI_CODEX_BIN", strings.TrimSpace(file.CodexBin)),
		DSHBin:              envOr("CAPRI_DSH_BIN", strings.TrimSpace(file.DSHBin)),
		HubURL:              envOr("HUB_URL", strings.TrimSpace(file.HubURL)),
		HubPairCode:         envOr("HUB_PAIR_CODE", strings.TrimSpace(file.HubPairCode)),
		HostToken:           os.Getenv("HOST_TOKEN"),
		HostID:              envOr("HOST_ID", strOr(strings.TrimSpace(file.HostID), DefaultHostID)),
		HostName:            envOr("HOST_NAME", strOr(strings.TrimSpace(file.HostName), DefaultHostName)),
		HubQUICPin:          strings.TrimSpace(envOr("HUB_QUIC_PIN", strings.TrimSpace(file.HubQUICPin))),
		HubQUICHost:         strings.TrimSpace(envOr("HUB_QUIC_HOST", strings.TrimSpace(file.HubQUICHost))),
		HubQUICDisable:      envFlag("HUB_QUIC_DISABLE", file.HubQUICDisable),
		AccessToken:         firstNonEmpty(os.Getenv("FE_TOKEN"), os.Getenv("ACCESS_TOKEN"), strings.TrimSpace(file.FEToken)),
		ResidentCap:         envResidentCap(),
		UsageLedger:         strings.TrimSpace(os.Getenv("USAGE_LEDGER")),
		IdemFile:            envOr("RELAY_IDEMPOTENCY_FILE", filepath.Join(Dir(), "relay-idempotency.jsonl")),
		Proxy:               proxyURL(os.Getenv("PROXY"), file.Proxy),
		NoProxy:             envOr("NO_PROXY", strings.TrimSpace(file.NoProxy)),
		AgentEnvVars:        file.AgentEnv,
		AgentProxy:          boolPtr(envFlag("AGENT_PROXY", file.ShouldAgentProxy())),
		HubProxy:            boolPtr(envFlag("HUB_PROXY", file.ShouldHubProxy())),

		GrokProcessIdleTimeout: grokProcessIdleTimeout(),
	}
}

// proxyURL 归一化代理地址：文件里可以只写 host:port，这里补上 http://
// 前缀，让 net/http 与 grok 都能直接当 URL 用。
func proxyURL(envVal, fileVal string) string {
	v := strings.TrimSpace(envVal)
	if v == "" {
		v = strings.TrimSpace(fileVal)
	}
	if v == "" {
		return ""
	}
	if !strings.Contains(v, "://") {
		v = "http://" + v
	}
	return v
}

// UsageLedgerDisabled reports whether USAGE_LEDGER explicitly turns the
// ledger off ("0" / "off" / "false" / "no"). Unset means enabled: the
// ledger is what keeps /usage history past the agent's session cleanup.
func (c Config) UsageLedgerDisabled() bool {
	switch strings.ToLower(strings.TrimSpace(c.UsageLedger)) {
	case "0", "off", "false", "no", "disable", "disabled":
		return true
	}
	return false
}

// GROK_PROCESS_IDLE_TIMEOUT accepts Go durations (e.g. 15m) or 0 to disable.
func grokProcessIdleTimeout() time.Duration {
	timeout, err := time.ParseDuration(strings.TrimSpace(os.Getenv("GROK_PROCESS_IDLE_TIMEOUT")))
	if err != nil || timeout < 0 {
		return 15 * time.Minute
	}
	return timeout
}

// envResidentCap reads RESIDENT_CAP. Unset → 0 (bridge default of 4).
// 0 or a non-positive / unparsable value → -1 (disable idle-unload).
func envResidentCap() int {
	v := strings.TrimSpace(os.Getenv("RESIDENT_CAP"))
	if v == "" {
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return -1
	}
	return n
}

// envFlag resolves a boolean that may come from the environment or
// config.json: HUB_QUIC_DISABLE=1 turns it on, =0 explicitly turns it off
// (so an env var can unset a value hand-written into the file), unset keeps
// the file value.
func envFlag(k string, fileVal bool) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(k))) {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	}
	return fileVal
}

// envOr is the string twin of envFlag: a non-empty environment value wins.
func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func boolPtr(v bool) *bool { return &v }

func strOr(v, def string) string {
	if v != "" {
		return v
	}
	return def
}

func firstNonEmpty(vs ...string) string {
	for _, v := range vs {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// bindAddr reads BIND (alias HOST_BIND), then config.json, then loopback.
func bindAddr(fileBind string) string {
	v := strings.TrimSpace(os.Getenv("BIND"))
	if v == "" {
		v = strings.TrimSpace(os.Getenv("HOST_BIND"))
	}
	if v == "" {
		v = strings.TrimSpace(fileBind)
	}
	if v == "" {
		return DefaultBindAddr
	}
	return strings.Trim(v, "[]")
}

// BindIsLoopback reports whether this bind address only accepts connections
// from the same machine. Empty means the Load() default (loopback).
func (c Config) BindIsLoopback() bool {
	switch c.BindAddr {
	case "", DefaultBindAddr, "localhost":
		return true
	}
	ip := net.ParseIP(c.BindAddr)
	return ip != nil && ip.IsLoopback()
}

// CheckBindPolicy refuses a token-free host API exposed beyond loopback:
// withAuth is open by design when FE_TOKEN is unset ("local trusted"), which
// is only safe while the socket is loopback-only. Non-loopback therefore
// requires a token (mirrors the hub's REQUIRE_FE_TOKEN fail-fast).
func CheckBindPolicy(c Config) error {
	if c.BindIsLoopback() || strings.TrimSpace(c.AccessToken) != "" {
		return nil
	}
	return fmt.Errorf(
		"listening on non-loopback %s without FE_TOKEN exposes the agent API to the local network; set FE_TOKEN, or use BIND=%s for same-machine only",
		c.BindAddr, DefaultBindAddr)
}
