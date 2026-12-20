package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"fyne.io/systray"
	"github.com/ncruces/zenity"

	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/procattr"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func checkInterval(f config.File) time.Duration {
	if f.UpdateCheckHours == nil {
		return 24 * time.Hour
	}
	hours := *f.UpdateCheckHours
	if hours < 1 || hours > 168 {
		return 0
	}
	return time.Duration(hours) * time.Hour
}

func automaticUpdate() bool {
	f, err := loadSettings()
	return err == nil && f.AutoUpdateWhenIdle && checkInterval(f) > 0
}

func (t *trayApp) clearStage() {
	if t.staged != "" {
		os.RemoveAll(t.staged)
		t.staged = ""
	}
}

func runUpdate(dir string, args ...string) (string, error) {
	cmd := exec.Command(filepath.Join(dir, "bin", "Capri-host.exe"), append([]string{"--tray-update"}, args...)...)
	procattr.HideConsole(cmd)
	b, err := cmd.CombinedOutput()
	value := strings.TrimSpace(string(b))
	if err != nil && value != "" {
		return "", errors.New(value)
	}
	return value, err
}

// One worker serializes clicks, periodic checks and idle retries.
func (t *trayApp) updateLoop() {
	exe, err := os.Executable()
	if err != nil {
		t.mUpdate.Disable()
		return
	}
	dir := filepath.Dir(exe)
	tick := time.NewTicker(30 * time.Second)
	defer tick.Stop()
	var last time.Time
	// A failed installation relaunched the previous tray. Avoid an update loop.
	if len(os.Args) == 5 && os.Args[1] == "--after-update" && os.Args[4] == "" {
		last = time.Now()
	}
	var version string
	for first := true; ; first = false {
		manual := false
		if !first {
			select {
			case <-tick.C:
			case <-t.mUpdate.ClickedCh:
				manual = true
			}
		}
		t.lifecycle.Lock()
		staged := t.staged != ""
		t.lifecycle.Unlock()
		cfg := t.settingsSnapshot()
		interval := checkInterval(cfg)
		due := time.Since(last) >= interval
		if !manual {
			if strings.HasPrefix(t.version, "dev") || interval == 0 || os.Getenv("CAPRI_HOST_BIN") != "" {
				continue
			}
			if (staged || !due) && (version == "" || !cfg.AutoUpdateWhenIdle) {
				continue
			}
		}
		t.mUpdate.Disable()
		if !staged && (manual || due) {
			t.mUpdate.SetTitle("正在检查更新…")
			last = time.Now()
			version, err = runUpdate(dir)
		}
		if err == nil {
			err = t.offerUpdate(dir, version, manual, staged)
		}
		if errors.Is(err, zenity.ErrCanceled) {
			version = ""
			err = nil
		}
		if err != nil {
			t.mUpdate.SetTitle("更新失败，重新检查…")
			logf("更新失败: %v", err)
			if manual {
				t.errorDialog("更新失败", err)
			}
			version = ""
			err = nil
		}
		t.mUpdate.Enable()
	}
}

func (t *trayApp) offerUpdate(dir, version string, manual, staged bool) error {
	if version == "" {
		t.mUpdate.SetTitle("检查更新…")
		if manual {
			_ = zenity.Info("已是最新版本 "+t.version, zenity.Title("Capri"))
		}
		return nil
	}
	if !staged {
		t.mUpdate.SetTitle("检查更新…（可用 " + version + "）")
		if manual {
			message := fmt.Sprintf("发现新版本 %s，当前版本 %s。\n下载完成后，若 Host 空闲，Capri 将自动重启。", version, t.version)
			if err := zenity.Question(message, zenity.Title("Capri"), zenity.OKLabel("下载并重启"), zenity.CancelLabel("取消")); err != nil {
				return err
			}
		} else if !automaticUpdate() {
			return nil
		}
		t.mUpdate.SetTitle("正在下载 " + version + "…")
		stage, err := runUpdate(dir, version, dir)
		if err != nil {
			return err
		}
		if !validStage(dir, stage) {
			return errors.New("更新包目录无效")
		}
		// Use this version's installer even when the new release changes
		// the tray's command line. Its own executable must be free to replace.
		if err := copyUpdate(filepath.Join(dir, "Capri.exe"), filepath.Join(stage, "apply.exe")); err != nil {
			os.RemoveAll(stage)
			return err
		}
		t.lifecycle.Lock()
		t.staged = stage
		t.lifecycle.Unlock()
	}
	t.lifecycle.Lock()
	defer t.lifecycle.Unlock()
	t.mUpdate.SetTitle("重启更新至 " + version + "…")
	if t.staged == "" || (!manual && !automaticUpdate()) {
		return nil
	}
	running := t.host.running()
	if running {
		if os.Getenv("CAPRI_HOST_BIN") != "" {
			t.clearStage()
			return errors.New("请先停止外部 Host 再更新 Capri")
		}
		idle, err := t.host.stopWhenIdle()
		if err != nil {
			t.clearStage()
			return err
		}
		if !idle {
			if automaticUpdate() {
				t.mUpdate.SetTitle("等待空闲更新至 " + version + "…")
			}
			if manual {
				_ = zenity.Info("Host 正忙。已下载更新，会话空闲后可从托盘重试。", zenity.Title("Capri"))
			}
			return nil
		}
	}
	helper := exec.Command(filepath.Join(t.staged, "apply.exe"), "--apply-update", strconv.Itoa(os.Getpid()), strconv.FormatBool(running))
	helper.Dir = dir
	if err := helper.Start(); err != nil {
		t.clearStage()
		if running {
			return errors.Join(err, t.host.start())
		}
		return err
	}
	systray.Quit()
	return nil
}

// An update must never fall back to killing a slow or unresponsive Host.
func (h *hostProc) stopWhenIdle() (bool, error) {
	h.mu.Lock()
	done, port, token := h.done, h.port, h.token
	h.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	env, err := newAPIClient(port, token).do(ctx, http.MethodPost, capri.HostQuitPath+"?whenIdle=1", nil)
	if env.Busy {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !env.OK {
		return false, errors.New("无法确认 Host 空闲状态")
	}
	select {
	case <-done:
		return true, nil
	case <-time.After(12 * time.Second):
		return false, errors.New("等待 Host 退出超时")
	}
}
