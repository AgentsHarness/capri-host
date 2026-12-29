package config

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
)

const (
	// DirName 是用户主目录下的配置目录名。
	DirName = ".capri-host"
	// FileName 是 GUI / 手写配置的文件名。
	FileName = "config.json"
	// HomeEnv 覆盖配置目录（测试与便携安装）。未设则用 ~/.capri-host。
	HomeEnv = "CAPRI_HOME"
)

// File 是 ~/.capri-host/config.json 的磁盘形状。环境变量仍然覆盖这里的字段。
// 带 json 标签的 app 专用项 host 的 Load() 会读到但忽略。
type File struct {
	Bind                string          `json:"bind,omitempty"`
	Port                int             `json:"port,omitempty"`
	HostID              string          `json:"host_id,omitempty"`
	HostName            string          `json:"host_name,omitempty"`
	HubURL              string          `json:"hub_url,omitempty"`
	HubPairCode         string          `json:"hub_pair_code,omitempty"`
	FEToken             string          `json:"fe_token,omitempty"`
	GrokBin             string          `json:"grok_bin,omitempty"`
	PiBin               string          `json:"pi_bin,omitempty"`
	PiSessionsDir       string          `json:"pi_sessions_dir,omitempty"`
	PiApprovalExtension string          `json:"pi_approval_extension,omitempty"`
	DefaultRuntime      string          `json:"default_runtime,omitempty"`
	RuntimeEnabled      map[string]bool `json:"runtime_enabled,omitempty"`
	AGYBin              string          `json:"agy_bin,omitempty"`
	CodexBin            string          `json:"codex_bin,omitempty"`
	DSHBin              string          `json:"dsh_bin,omitempty"`
	OpenCodeBin         string          `json:"opencode_bin,omitempty"`
	// AgentEnv 是额外传给本机 grok agent 子进程的环境变量。代理变量由
	// proxy / agent_proxy 生成；这里同名的键优先，其余变量继续从 host
	// 进程继承。
	AgentEnv   map[string]string `json:"agent_env,omitempty"`
	HubQUICPin string            `json:"hub_quic_pin,omitempty"`
	// HubQUICHost 覆盖 QUIC 拨号目标（hub_quic_host，host 或 host:port）。
	// hub_url 解析到 CDN 时必须设置：Cloudflare 只转发 TCP，UDP 会被静默
	// 丢弃，QUIC 表现为无响应超时并回退 WebSocket。
	HubQUICHost string `json:"hub_quic_host,omitempty"`
	// HubQUIC 显式开启优先使用 QUIC（hub_quic）。默认 false，直接使用 WebSocket。
	// 开启后若 QUIC 握手/连接失败会自动回退 WebSocket。
	HubQUIC bool `json:"hub_quic,omitempty"`

	// Proxy / NoProxy 是出网代理地址。留空时 macOS 上改读系统网络设置里的
	// HTTP/HTTPS/SOCKS 代理；系统也没开才是直连。
	Proxy   string `json:"proxy,omitempty"`
	NoProxy string `json:"no_proxy,omitempty"`

	// AgentProxy / HubProxy 决定上方的代理给谁用：前者写进本机拉起的
	// grok agent 子进程环境，后者给 hub 中继（HTTP 配对 / WS / QUIC）。
	// nil = 缺省，视为开启（沿用拆分前「一处配置两边都走」的行为）。
	// 关掉某一个就让它直连，另一个不受影响。
	AgentProxy *bool `json:"agent_proxy,omitempty"`
	HubProxy   *bool `json:"hub_proxy,omitempty"`

	// StartHostOnLaunch 由菜单栏应用读取：打开应用时是否自动拉起 host。
	// nil = 缺省（视为 true）。
	StartHostOnLaunch *bool `json:"start_host_on_launch,omitempty"`
	// StartAtLogin 由菜单栏应用读取并同步到系统登录项。
	StartAtLogin *bool `json:"start_at_login,omitempty"`
	// KeepAwake 由托盘读取：是否阻止系统休眠。
	KeepAwake *bool `json:"keep_awake,omitempty"`
	// nil 表示每天检查，0 表示仅手动。自动安装须显式开启。
	UpdateCheckHours   *int `json:"update_check_hours,omitempty"`
	AutoUpdateWhenIdle bool `json:"auto_update_when_idle,omitempty"`
}

// ShouldKeepAwake 缺省为 false。
func (f File) ShouldKeepAwake() bool {
	if f.KeepAwake == nil {
		return false
	}
	return *f.KeepAwake
}

// ShouldAgentProxy 缺省为 true：代理地址配了就默认给 agent 用。
func (f File) ShouldAgentProxy() bool {
	if f.AgentProxy == nil {
		return true
	}
	return *f.AgentProxy
}

// ShouldHubProxy 缺省为 true：代理地址配了就默认给 hub 中继用。
func (f File) ShouldHubProxy() bool {
	if f.HubProxy == nil {
		return true
	}
	return *f.HubProxy
}

// ShouldStartHostOnLaunch 缺省为 true（第一次装上就想用）。
func (f File) ShouldStartHostOnLaunch() bool {
	if f.StartHostOnLaunch == nil {
		return true
	}
	return *f.StartHostOnLaunch
}

// ShouldStartAtLogin 缺省为 false，要用户显式勾选。
func (f File) ShouldStartAtLogin() bool {
	if f.StartAtLogin == nil {
		return false
	}
	return *f.StartAtLogin
}

// ListenPort 是文件里的端口，0 / 缺省视为 8765。
func (f File) ListenPort() int {
	if f.Port > 0 {
		return f.Port
	}
	return 8765
}

// Dir 是配置目录：CAPRI_HOME 或 ~/.capri-host。
func Dir() string {
	if v := strings.TrimSpace(os.Getenv(HomeEnv)); v != "" {
		return v
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return DirName
	}
	return filepath.Join(home, DirName)
}

// Path 是 config.json 的绝对路径。
func Path() string {
	return filepath.Join(Dir(), FileName)
}

// HubStatePath 是配对凭证 hub.json 的绝对路径。
//
// 三个程序都要碰这个文件：host 启动时读它来免配对码重连，Capri.app 与
// Capri.exe 读它来分辨「已经配对过」和「需要新配对码」。路径在这里推导
// 一次，免得三处各写一份再慢慢漂开。
func HubStatePath() string {
	return filepath.Join(Dir(), "hub.json")
}

// LoadFile 读 config.json。文件不存在返回零值 File、nil error。
func LoadFile() (File, error) {
	b, err := os.ReadFile(Path())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return File{}, nil
		}
		return File{}, err
	}
	var f File
	if err := json.Unmarshal(b, &f); err != nil {
		return File{}, err
	}
	return f, nil
}

// UpdateFile applies fn to the config.json on disk, creating it when absent.
//
// Read-modify-write on purpose: this file is shared. Capri.app owns the
// start_host_on_launch / start_at_login keys, the user may have hand-edited
// anything, and the host only ever wants to stamp one key of its own — writing
// a File built from scratch would silently drop the rest.
//
// The lock is cross-process: the host, the tray and Capri.app all write this
// file, and an in-process mutex would not stop the other two.
func UpdateFile(fn func(*File)) error {
	return UpdateFileChecked(func(f *File) error {
		fn(f)
		return nil
	})
}

// UpdateFileChecked validates against the same locked revision that is saved.
func UpdateFileChecked(fn func(*File) error) error {
	return withFileLock(func() error {
		var f File
		var extra map[string]json.RawMessage
		data, err := os.ReadFile(Path())
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err == nil {
			if err := json.Unmarshal(data, &f); err != nil {
				return err
			}
			// A newer tray or a hand-edited file can have keys this Host
			// doesn't know. Keep them on disk, out of the public File API.
			if err := json.Unmarshal(data, &extra); err != nil {
				return err
			}
			t := reflect.TypeOf(f)
			for i := range t.NumField() {
				key, _, _ := strings.Cut(t.Field(i).Tag.Get("json"), ",")
				delete(extra, key)
			}
		}
		if err := fn(&f); err != nil {
			return err
		}
		if len(extra) == 0 {
			return saveFile(f)
		}
		updated, err := json.Marshal(f)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(updated, &extra); err != nil {
			return err
		}
		return saveFile(extra)
	})
}

// SaveFile 原子写入 config.json（目录 0755，文件 0600：里面可能有 FE_TOKEN）。
func SaveFile(f File) error {
	return withFileLock(func() error { return saveFile(f) })
}

func withFileLock(fn func() error) error {
	if err := os.MkdirAll(Dir(), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(Dir(), FileName+".lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := flock(f); err != nil {
		return err
	}
	defer funlock(f)
	return fn()
}

func saveFile(f any) error {
	dir := Dir()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	tmp, err := os.CreateTemp(dir, FileName+".tmp.*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	ok := false
	defer func() {
		if !ok {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(b); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, Path()); err != nil {
		return err
	}
	ok = true
	return nil
}
