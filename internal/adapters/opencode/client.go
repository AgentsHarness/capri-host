package opencode

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

var errServerNotRunning = errors.New("OpenCode 服务未运行")

type serverEndpoint struct {
	url      string
	password string
	pid      int
}

type serviceJSON struct {
	URL      string `json:"url"`
	Password string `json:"password"`
	PID      int    `json:"pid"`
}

type apiError struct {
	Status  int
	Message string
}

func (e *apiError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return fmt.Sprintf("OpenCode API 错误 (%d)", e.Status)
}

func mapAPIError(err error) error {
	if err == nil {
		return nil
	}
	var ae *apiError
	if errors.As(err, &ae) {
		switch ae.Status {
		case http.StatusNotFound:
			return protocol.ErrNotFound
		case http.StatusConflict:
			return protocol.ErrConflict
		case http.StatusBadRequest:
			return fmt.Errorf("%w: %s", protocol.ErrInvalid, ae.Message)
		}
	}
	return err
}

func (d *Driver) env(name string) string {
	prefix := name + "="
	for _, entry := range d.Env {
		if value, ok := strings.CutPrefix(entry, prefix); ok {
			return value
		}
	}
	return os.Getenv(name)
}

func (d *Driver) httpClient() *http.Client {
	if d.HTTPClient != nil {
		return d.HTTPClient
	}
	d.clientOnce.Do(func() {
		d.restClient = &http.Client{
			Transport: &http.Transport{
				DialContext:         (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
				MaxIdleConnsPerHost: 16,
				IdleConnTimeout:     60 * time.Second,
			},
		}
		d.sseClient = &http.Client{
			Transport: &http.Transport{
				DialContext: (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			},
		}
	})
	return d.restClient
}

func (d *Driver) streamClient() *http.Client {
	if d.HTTPClient != nil {
		return d.HTTPClient
	}
	d.httpClient()
	return d.sseClient
}

func (d *Driver) stateDirs() []string {
	if d.StateDir != "" {
		return []string{d.StateDir}
	}
	var dirs []string
	if xdg := strings.TrimSpace(d.env("XDG_STATE_HOME")); filepath.IsAbs(xdg) {
		dirs = append(dirs, filepath.Join(xdg, "opencode"))
	}
	if home := strings.TrimSpace(d.env("HOME")); filepath.IsAbs(home) {
		dirs = append(dirs, filepath.Join(home, ".local", "state", "opencode"))
	} else if home, err := os.UserHomeDir(); err == nil && home != "" {
		dirs = append(dirs, filepath.Join(home, ".local", "state", "opencode"))
	}
	return dirs
}

func (d *Driver) configDirs() []string {
	var dirs []string
	if xdg := strings.TrimSpace(d.env("XDG_CONFIG_HOME")); filepath.IsAbs(xdg) {
		dirs = append(dirs, filepath.Join(xdg, "opencode"))
	}
	if home := strings.TrimSpace(d.env("HOME")); filepath.IsAbs(home) {
		dirs = append(dirs, filepath.Join(home, ".config", "opencode"))
	} else if home, err := os.UserHomeDir(); err == nil && home != "" {
		dirs = append(dirs, filepath.Join(home, ".config", "opencode"))
	}
	return dirs
}

func (d *Driver) configPaths() []string {
	var paths []string
	for _, dir := range d.configDirs() {
		paths = append(paths, filepath.Join(dir, "opencode.json"), filepath.Join(dir, "opencode.jsonc"))
	}
	return paths
}

func (d *Driver) dbPath() string {
	if d.DBPath != "" {
		if info, err := os.Stat(d.DBPath); err == nil && !info.IsDir() {
			return d.DBPath
		}
		return ""
	}
	var candidates []string
	if d.StateDir != "" {
		candidates = append(candidates, filepath.Join(d.StateDir, "opencode.db"))
	} else {
		if xdg := strings.TrimSpace(d.env("XDG_DATA_HOME")); filepath.IsAbs(xdg) {
			candidates = append(candidates, filepath.Join(xdg, "opencode", "opencode.db"))
		}
		if home := strings.TrimSpace(d.env("HOME")); filepath.IsAbs(home) {
			candidates = append(candidates, filepath.Join(home, ".local", "share", "opencode", "opencode.db"))
		} else if home, err := os.UserHomeDir(); err == nil && home != "" {
			candidates = append(candidates, filepath.Join(home, ".local", "share", "opencode", "opencode.db"))
		}
	}
	for _, path := range candidates {
		if info, err := os.Stat(path); err == nil && !info.IsDir() {
			return path
		}
	}
	return ""
}

func (d *Driver) hasLocalDB() bool {
	return d.dbPath() != ""
}

func (d *Driver) readServiceJSON(extraDir string) (serverEndpoint, bool) {
	dirs := d.stateDirs()
	if extraDir != "" {
		dirs = append([]string{extraDir}, dirs...)
	}
	for _, dir := range dirs {
		data, err := os.ReadFile(filepath.Join(dir, "service.json"))
		if err != nil {
			continue
		}
		var svc serviceJSON
		if json.Unmarshal(data, &svc) != nil || strings.TrimSpace(svc.URL) == "" {
			continue
		}
		return serverEndpoint{
			url:      strings.TrimRight(strings.TrimSpace(svc.URL), "/"),
			password: svc.Password,
			pid:      svc.PID,
		}, true
	}
	return serverEndpoint{}, false
}

func (d *Driver) authHeader(password string) string {
	if password == "" {
		return ""
	}
	return "Basic " + base64.StdEncoding.EncodeToString([]byte("opencode:"+password))
}

func (d *Driver) probeInfo(ctx context.Context, ep serverEndpoint) (serverEndpoint, error) {
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, ep.url+"/api/info", nil)
	if err != nil {
		return serverEndpoint{}, err
	}
	if auth := d.authHeader(ep.password); auth != "" {
		req.Header.Set("Authorization", auth)
	}
	resp, err := d.httpClient().Do(req)
	if err != nil {
		return serverEndpoint{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return serverEndpoint{}, &apiError{Status: resp.StatusCode, Message: "OpenCode 服务鉴权或探测失败"}
	}
	var info struct {
		PID int `json:"pid"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&info)
	if info.PID > 0 {
		ep.pid = info.PID
	}
	return ep, nil
}

func (d *Driver) endpoint(ctx context.Context, autoStart bool) (serverEndpoint, error) {
	if d.BaseURL != "" {
		ep := serverEndpoint{
			url:      strings.TrimRight(d.BaseURL, "/"),
			password: d.Password,
		}
		d.epMu.RLock()
		cached := d.ep
		d.epMu.RUnlock()
		if cached.url == ep.url && cached.password == ep.password {
			return cached, nil
		}
		d.epMu.Lock()
		d.ep = ep
		d.epMu.Unlock()
		return ep, nil
	}
	if envURL := strings.TrimSpace(d.env("OPENCODE_SERVER_URL")); envURL != "" {
		ep := serverEndpoint{
			url:      strings.TrimRight(envURL, "/"),
			password: d.env("OPENCODE_SERVER_PASSWORD"),
		}
		return ep, nil
	}
	d.epMu.RLock()
	cached := d.ep
	d.epMu.RUnlock()
	if cached.url != "" {
		if probed, err := d.probeInfo(ctx, cached); err == nil {
			d.epMu.Lock()
			d.ep = probed
			d.epMu.Unlock()
			return probed, nil
		}
	}
	if ep, ok := d.readServiceJSON(""); ok {
		if probed, err := d.probeInfo(ctx, ep); err == nil {
			d.epMu.Lock()
			d.ep = probed
			d.epMu.Unlock()
			return probed, nil
		}
	}
	if !autoStart || d.Bin == "" {
		return serverEndpoint{}, errServerNotRunning
	}
	d.startMu.Lock()
	defer d.startMu.Unlock()
	// Re-check under lock in case another goroutine started the server.
	if ep, ok := d.readServiceJSON(""); ok {
		if probed, err := d.probeInfo(ctx, ep); err == nil {
			d.epMu.Lock()
			d.ep = probed
			d.epMu.Unlock()
			return probed, nil
		}
	}
	startCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	home := d.env("HOME")
	if home == "" {
		home, _ = os.UserHomeDir()
	}
	bin := d.Executable()
	if _, err := stdio.RunCommand(startCtx, bin, stdio.WithBinPath(bin, d.Env), home, "service", "start"); err != nil {
		return serverEndpoint{}, fmt.Errorf("启动 OpenCode 服务失败: %w", err)
	}
	extraStateDir := ""
	if _, ok := d.readServiceJSON(""); !ok {
		if out, err := stdio.RunCommand(startCtx, bin, stdio.WithBinPath(bin, d.Env), home, "debug", "paths"); err == nil {
			for line := range strings.Lines(stdio.Text(out)) {
				fields := strings.Fields(line)
				if len(fields) >= 2 && fields[0] == "state" && filepath.IsAbs(fields[1]) {
					extraStateDir = fields[1]
					break
				}
			}
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if ep, ok := d.readServiceJSON(extraStateDir); ok {
			if probed, err := d.probeInfo(ctx, ep); err == nil {
				d.epMu.Lock()
				d.ep = probed
				d.epMu.Unlock()
				return probed, nil
			}
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			break
		}
		select {
		case <-ctx.Done():
			return serverEndpoint{}, ctx.Err()
		case <-time.After(150 * time.Millisecond):
		}
	}
	return serverEndpoint{}, errServerNotRunning
}

func (d *Driver) cachedPID() int {
	d.epMu.RLock()
	defer d.epMu.RUnlock()
	return d.ep.pid
}

func withLocation(path, cwd string) string {
	if cwd == "" {
		return path
	}
	sep := "?"
	if strings.Contains(path, "?") {
		sep = "&"
	}
	return path + sep + "location%5Bdirectory%5D=" + url.QueryEscape(cwd)
}

func (d *Driver) doJSON(ctx context.Context, autoStart bool, method, path string, body any, out any) error {
	ep, err := d.endpoint(ctx, autoStart)
	if err != nil {
		return err
	}
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, ep.url+path, reader)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if auth := d.authHeader(ep.password); auth != "" {
		req.Header.Set("Authorization", auth)
	}
	resp, err := d.httpClient().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := strings.TrimSpace(string(raw))
		var structured struct {
			Code    any    `json:"code"`
			Message string `json:"message"`
			Error   any    `json:"error"`
		}
		if json.Unmarshal(raw, &structured) == nil {
			if resp.StatusCode == http.StatusConflict && structured.Code == protocol.SessionInUseCode {
				return protocol.ErrSessionInUse
			}
			if structured.Message != "" {
				msg = structured.Message
			} else if s, ok := structured.Error.(string); ok && s != "" {
				msg = s
			} else if m, ok := structured.Error.(map[string]any); ok {
				if s, ok := m["message"].(string); ok && s != "" {
					msg = s
				}
			}
		}
		if len(msg) > 512 {
			msg = msg[:512]
		}
		return &apiError{Status: resp.StatusCode, Message: msg}
	}
	if out == nil || len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	return json.Unmarshal(raw, out)
}

func (d *Driver) getData(ctx context.Context, autoStart bool, path string, out any) error {
	var env struct {
		Data json.RawMessage `json:"data"`
	}
	if err := d.doJSON(ctx, autoStart, http.MethodGet, path, nil, &env); err != nil {
		return err
	}
	if out == nil || len(env.Data) == 0 {
		return nil
	}
	return json.Unmarshal(env.Data, out)
}

func (d *Driver) postData(ctx context.Context, path string, body any, out any) error {
	var env struct {
		Data json.RawMessage `json:"data"`
	}
	if err := d.doJSON(ctx, true, http.MethodPost, path, body, &env); err != nil {
		return err
	}
	if out == nil || len(env.Data) == 0 {
		return nil
	}
	return json.Unmarshal(env.Data, out)
}

// ensureSSE starts a single background SSE reader for the driver if not already running.
func (d *Driver) ensureSSE() {
	d.sseMu.Lock()
	defer d.sseMu.Unlock()
	if d.sseRunning || d.archiveClosed.Load() {
		return
	}
	sseCtx, cancel := context.WithCancel(context.Background())
	d.sseCancel = cancel
	d.sseRunning = true
	d.sseReady = make(chan struct{})
	go d.runSSE(sseCtx)
}

func (d *Driver) stopSSE() {
	d.sseMu.Lock()
	if d.sseCancel != nil {
		d.sseCancel()
	}
	d.sseCancel = nil
	d.sseRunning = false
	d.sseMu.Unlock()
}

func (d *Driver) runSSE(ctx context.Context) {
	backoff := 200 * time.Millisecond
	for ctx.Err() == nil {
		connected := false
		_ = d.readEvents(ctx, "/api/event", func() {
			connected = true
			for _, p := range d.snapshotPeers() {
				p.recoverStream(ctx)
			}
			d.sseMu.Lock()
			if ctx.Err() == nil {
				close(d.sseReady)
			}
			d.sseMu.Unlock()
		}, d.routeEvent)
		if ctx.Err() != nil {
			return
		}
		if connected {
			d.sseMu.Lock()
			if ctx.Err() != nil {
				d.sseMu.Unlock()
				return
			}
			ready := make(chan struct{})
			d.sseReady = ready
			d.sseMu.Unlock()
			go d.checkOutage(ctx, ready)
			backoff = 200 * time.Millisecond
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

func (d *Driver) checkOutage(ctx context.Context, ready <-chan struct{}) {
	select {
	case <-ctx.Done():
	case <-ready:
	case <-time.After(30 * time.Second):
		for _, p := range d.snapshotPeers() {
			p.eventMu.Lock()
			select {
			case <-ready:
			default:
				p.endExecution(*disconnectedEvent())
			}
			p.eventMu.Unlock()
		}
	}
}

func (d *Driver) waitSSEReady(ctx context.Context) error {
	d.sseMu.Lock()
	ready := d.sseReady
	d.sseMu.Unlock()
	if ready == nil {
		return nil
	}
	select {
	case <-ready:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(5 * time.Second):
		return errors.New("OpenCode 事件流连接超时")
	}
}

func (d *Driver) readEvents(ctx context.Context, path string, onConnect func(), handle func(ocEvent)) error {
	ep, err := d.endpoint(ctx, false)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ep.url+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")
	if auth := d.authHeader(ep.password); auth != "" {
		req.Header.Set("Authorization", auth)
	}
	resp, err := d.streamClient().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return &apiError{Status: resp.StatusCode}
	}
	if onConnect != nil {
		onConnect()
	}
	reader := bufio.NewReaderSize(resp.Body, 64<<10)
	var dataBuf strings.Builder
	dispatch := func() {
		var ev ocEvent
		if json.Unmarshal([]byte(dataBuf.String()), &ev) == nil && ev.Type != "" && ev.Type != "server.connected" {
			handle(ev)
		}
		dataBuf.Reset()
	}
	for {
		line, err := reader.ReadString('\n')
		if len(line) > 0 {
			trimmed := strings.TrimRight(line, "\r\n")
			if trimmed == "" {
				if dataBuf.Len() > 0 {
					dispatch()
				}
			} else if after, ok := strings.CutPrefix(trimmed, "data:"); ok {
				if dataBuf.Len() > 0 {
					dataBuf.WriteByte('\n')
				}
				dataBuf.WriteString(strings.TrimPrefix(after, " "))
			}
		}
		if err != nil {
			if dataBuf.Len() > 0 {
				dispatch()
			}
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}
