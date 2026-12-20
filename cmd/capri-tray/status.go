// Untagged for the same reason as urls.go: rendering a snapshot into a line of
// text involves no platform API, and this is the piece whose wording users
// actually read — it belongs under `go test ./...`.

package main

import (
	"fmt"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/hubstate"
)

// statusText is the link summary shown in the tooltip and tray menu.
//
// The distinction between "未配对" and "连接中…" is the whole reason the host's
// client grew a State method: previously nothing could tell them apart, so a
// host that had never been paired looked identical to one whose hub was simply
// down, and the only remedy offered for either was to restart the process.
//
// hostRunning comes first because a stopped host is not a disconnected hub:
// reporting "未连接" for a process the user just stopped would send them
// looking at the network.
func statusText(hostRunning bool, st hubstate.State, stateErr string) string {
	if !hostRunning {
		return "Host 未运行"
	}
	if stateErr != "" && !st.Configured {
		return "Host 未就绪"
	}
	switch {
	case !st.Configured:
		return "本机模式（未配置 hub）"
	case !st.Paired:
		return "未配对"
	case st.Connected:
		if st.Transport != "" {
			return "已连接（" + strings.ToUpper(st.Transport) + "）"
		}
		return "已连接"
	case st.LastError != "":
		return "未连接"
	default:
		return "连接中…"
	}
}

// menuStatusLine appears below the tray version, even when Host is stopped.
func menuStatusLine(running bool, port int, st hubstate.State) string {
	if !running {
		return "Host 已停止"
	}
	hostStatus := fmt.Sprintf("Host 运行中 :%d", port)
	if !st.Configured {
		return hostStatus
	}
	return hostStatus + " · Hub " + statusText(running, st, "")
}

func humanDuration(sec int64) string {
	d := time.Duration(sec) * time.Second
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%d 秒", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%d 分钟", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%d 小时 %d 分", int(d.Hours()), int(d.Minutes())%60)
	default:
		return fmt.Sprintf("%d 天 %d 小时", int(d.Hours())/24, int(d.Hours())%24)
	}
}
