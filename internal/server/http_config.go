package server

import (
	"context"
	"errors"
	"net/http"
	"os"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/catalog"
	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type hostConfigResponse struct {
	RuntimeSwitches   bool        `json:"runtimeSwitches,omitempty"`
	RuntimeHotReload  bool        `json:"runtimeHotReload,omitempty"`
	CapabilityVersion int         `json:"capabilityVersion"`
	RuntimeEnv        []string    `json:"runtimeEnv,omitempty"`
	OK                bool        `json:"ok"`
	Error             string      `json:"error,omitempty"`
	Config            config.File `json:"config"`
	Running           struct {
		InstanceID string `json:"instanceId"`
		Port       int    `json:"port"`
		Bind       string `json:"bind"`
		HostID     string `json:"hostId"`
		HostName   string `json:"hostName"`
	} `json:"running"`
}

type hostConfigUpdate struct {
	DetectRuntimes bool `json:"detect_runtimes"`
	catalog.RuntimePatch
	runtimeConfigUpdate
	Bind               *string            `json:"bind"`
	Port               *int               `json:"port"`
	HostID             *string            `json:"host_id"`
	HostName           *string            `json:"host_name"`
	HubURL             *string            `json:"hub_url"`
	FEToken            *string            `json:"fe_token"`
	AgentEnv           *map[string]string `json:"agent_env"`
	Proxy              *string            `json:"proxy"`
	NoProxy            *string            `json:"no_proxy"`
	AgentProxy         *bool              `json:"agent_proxy"`
	HubProxy           *bool              `json:"hub_proxy"`
	HubQUIC            *bool              `json:"hub_quic"`
	StartHostOnLaunch  *bool              `json:"start_host_on_launch"`
	StartAtLogin       *bool              `json:"start_at_login"`
	KeepAwake          *bool              `json:"keep_awake"`
	UpdateCheckHours   *int               `json:"update_check_hours"`
	AutoUpdateWhenIdle *bool              `json:"auto_update_when_idle"`
}

func (s *Server) handleGetHostConfig(w http.ResponseWriter, r *http.Request) {
	cfgFile, err := config.LoadFile()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{
			"ok": false, "error": "读取配置文件失败: " + err.Error(),
		})
		return
	}

	_, live := s.bridge.(protocol.RuntimeConfigurer)
	s.writeHostConfig(w, cfgFile, live)
}

func (s *Server) writeHostConfig(w http.ResponseWriter, cfgFile config.File, live bool) {
	var resp hostConfigResponse
	resp.OK = true
	resp.RuntimeHotReload = live
	_, resp.RuntimeSwitches = s.bridge.(protocol.RuntimeConfigurer)
	resp.CapabilityVersion = capri.CapabilityVersion
	resp.Running.InstanceID = hostInstanceID
	for _, key := range []string{"CAPRI_DEFAULT_RUNTIME", "GROK_BIN", "PI_BIN", "CAPRI_PI_SESSIONS_DIR", "CAPRI_PI_APPROVAL_EXTENSION", "CAPRI_AGY_BIN", "CAPRI_CODEX_BIN", "CAPRI_DSH_BIN", "CAPRI_OPENCODE_BIN"} {
		if os.Getenv(key) != "" {
			resp.RuntimeEnv = append(resp.RuntimeEnv, key)
		}
	}
	resp.Config = cfgFile
	resp.Running.Port = s.cfg.Port
	resp.Running.Bind = s.cfg.BindAddr
	resp.Running.HostID = s.cfg.HostID
	resp.Running.HostName = s.cfg.HostName

	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handlePostHostConfig(w http.ResponseWriter, r *http.Request) {
	var body hostConfigUpdate
	if err := readJSON(r, &body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "无效的请求格式"})
		return
	}

	if body.Port != nil && *body.Port <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "端口必须是正整数"})
		return
	}

	if hours := body.UpdateCheckHours; hours != nil && (*hours < 0 || *hours > 168) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "更新检查间隔须为 0 至 168 小时"})
		return
	}

	manager, live := s.bridge.(protocol.RuntimeConfigurer)
	runtimeEdit := body.RuntimePatch != (catalog.RuntimePatch{})
	if live && (runtimeEdit || body.DetectRuntimes) {
		s.runtimeMu.Lock()
		defer s.runtimeMu.Unlock()
	}
	if body.DetectRuntimes {
		if body != (hostConfigUpdate{DetectRuntimes: true}) {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "刷新运行时请单独提交"})
			return
		}
		file, err := catalog.AutoDetect(r.Context())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": "保存探测路径失败: " + err.Error()})
			return
		}
		if refresher, ok := s.bridge.(protocol.RuntimeRefresher); ok {
			refresher.RefreshRuntimes()
		}
		s.writeHostConfig(w, file, live)
		return
	}
	if live && body.RuntimeEnabled != nil {
		for id, enabled := range *body.RuntimeEnabled {
			if !enabled && manager.RuntimeBusy(id) {
				writeJSON(w, http.StatusConflict, map[string]any{"ok": false, "error": id + " 正在执行任务，请等任务结束后再关闭"})
				return
			}
		}
	}
	var renameName string
	var validationErr error
	var saved config.File
	err := config.UpdateFileChecked(func(f *config.File) error {
		validationErr = body.RuntimePatch.Apply(f)
		if validationErr == nil {
			validationErr = body.runtimeConfigUpdate.apply(f)
		}
		if validationErr != nil {
			return validationErr
		}
		if body.Bind != nil {
			f.Bind = strings.TrimSpace(*body.Bind)
		}
		if body.Port != nil {
			f.Port = *body.Port
		}
		if body.HostID != nil && strings.TrimSpace(*body.HostID) != "" {
			f.HostID = strings.TrimSpace(*body.HostID)
		}
		if body.HostName != nil && strings.TrimSpace(*body.HostName) != "" {
			newName := strings.TrimSpace(*body.HostName)
			if newName != f.HostName {
				renameName = newName
			}
			f.HostName = newName
		}
		if body.HubURL != nil {
			f.HubURL = strings.TrimSpace(*body.HubURL)
		}
		if body.FEToken != nil {
			f.FEToken = strings.TrimSpace(*body.FEToken)
		}
		if body.AgentEnv != nil {
			f.AgentEnv = *body.AgentEnv
		}
		if body.Proxy != nil {
			f.Proxy = strings.TrimSpace(*body.Proxy)
		}
		if body.NoProxy != nil {
			f.NoProxy = strings.TrimSpace(*body.NoProxy)
		}
		if body.AgentProxy != nil {
			f.AgentProxy = body.AgentProxy
		}
		if body.HubProxy != nil {
			f.HubProxy = body.HubProxy
		}
		if body.HubQUIC != nil {
			f.HubQUIC = *body.HubQUIC
		}
		if body.StartHostOnLaunch != nil {
			f.StartHostOnLaunch = body.StartHostOnLaunch
		}
		if body.StartAtLogin != nil {
			f.StartAtLogin = body.StartAtLogin
		}
		if body.KeepAwake != nil {
			f.KeepAwake = body.KeepAwake
		}
		if body.UpdateCheckHours != nil {
			f.UpdateCheckHours = body.UpdateCheckHours
		}
		if body.AutoUpdateWhenIdle != nil {
			f.AutoUpdateWhenIdle = *body.AutoUpdateWhenIdle
		}
		bind := strings.TrimSpace(f.Bind)
		if bind != "" && bind != "127.0.0.1" && bind != "localhost" && bind != "::1" && strings.TrimSpace(f.FEToken) == "" {
			validationErr = errors.New("局域网访问（" + bind + "）必须设置本机钥匙（FE_TOKEN），或改回仅本机访问")
			return validationErr
		}
		saved = *f
		return nil
	})
	if validationErr != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": validationErr.Error()})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{
			"ok": false, "error": "保存配置文件失败: " + err.Error(),
		})
		return
	}

	if live && runtimeEdit {
		effective := s.cfg.WithRuntimeCommands(saved)
		live = manager.ConfigureRuntimes(effective.DefaultRuntime, body.Paths(effective), saved.RuntimeEnabled)
	}

	if renameName != "" {
		if ctl := s.hubController(); ctl != nil {
			ctx, cancel := context.WithTimeout(context.Background(), hostRenameTimeout)
			_ = ctl.Rename(ctx, renameName)
			cancel()
		}
	}

	s.writeHostConfig(w, saved, live)
}
