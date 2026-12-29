package rpc

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func (d *Driver) agyHome() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	if override := d.env("HOME"); filepath.IsAbs(override) && runtime.GOOS != "windows" {
		home = override
	}
	return home, nil
}

func (d *Driver) agyMCPConfigPath() (string, error) {
	home, err := d.agyHome()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".gemini", "config", "mcp_config.json"), nil
}

func (d *Driver) agyMCPConfig() (map[string]agyMCPServer, error) {
	path, err := d.agyMCPConfigPath()
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(string(data)) == "" {
		return nil, nil
	}
	var doc struct {
		MCPServers map[string]agyMCPServer `json:"mcpServers"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, errors.New("Antigravity MCP 配置文件格式无效")
	}
	return doc.MCPServers, nil
}

type agyMCPServer struct {
	Command   string            `json:"command"`
	Args      []string          `json:"args"`
	Env       map[string]string `json:"env"`
	ServerURL string            `json:"serverUrl"`
	URL       string            `json:"url"`
	Headers   map[string]string `json:"headers"`
	Disabled  bool              `json:"disabled"`
}

func agyMCPSource(server agyMCPServer) string {
	rawURL := strings.TrimSpace(cmp.Or(server.ServerURL, server.URL))
	if rawURL != "" {
		if parsed, err := url.Parse(rawURL); err == nil && parsed.Host != "" {
			clean := parsed.Scheme + "://" + parsed.Host + parsed.Path
			return "http · " + stdio.RedactText(clean)
		}
		return "http"
	}
	if cmd := strings.TrimSpace(server.Command); cmd != "" {
		return "stdio · " + stdio.RedactText(filepath.Base(cmd))
	}
	return "stdio"
}

func (d *Driver) agyMCPList(ctx context.Context, _ protocol.HistorySource, _ json.RawMessage) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	servers, err := d.agyMCPConfig()
	if err != nil {
		return nil, err
	}
	rows := make([]object, 0, len(servers))
	for name, server := range servers {
		if strings.TrimSpace(name) == "" {
			continue
		}
		status := "configured"
		if server.Disabled {
			status = "disabled"
		}
		rows = append(rows, object{
			"name":   name,
			"source": agyMCPSource(server),
			"status": status,
			"tools":  []object{},
		})
	}
	slices.SortFunc(rows, func(a, b object) int {
		return strings.Compare(stdio.Text(a["name"]), stdio.Text(b["name"]))
	})
	return rows, nil
}

func validAGYMCPName(name string) bool {
	return stdio.Positional(name) && !strings.ContainsAny(name, "/\\\r\n")
}

func (d *Driver) agyMCPManage(ctx context.Context, _ protocol.HistorySource, raw json.RawMessage) (any, error) {
	var body object
	if len(raw) == 0 || json.Unmarshal(raw, &body) != nil {
		return nil, protocol.ErrInvalid
	}
	bin := d.Executable()
	if bin == "" {
		return nil, protocol.ErrUnsupported
	}
	name := strings.TrimSpace(stdio.Text(body["name"]))
	if !validAGYMCPName(name) {
		return nil, protocol.ErrInvalid
	}
	var args []string
	switch actionName(body) {
	case "toggle":
		enabled, ok := body["enabled"].(bool)
		if !ok {
			return nil, protocol.ErrInvalid
		}
		sub := "disable"
		if enabled {
			sub = "enable"
		}
		args = []string{"mcp", sub, name}
	case "remove":
		args = []string{"mcp", "remove", name}
	case "add":
		addArgs, err := agyMCPAddArgs(name, body)
		if err != nil {
			return nil, err
		}
		args = addArgs
	default:
		return nil, protocol.ErrInvalid
	}
	home, err := d.agyHome()
	if err != nil {
		return nil, err
	}
	callCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if _, err := stdio.RunCommand(callCtx, bin, stdio.WithBinPath(bin, d.Env), home, args...); err != nil {
		return nil, agyError(err)
	}
	return object{"name": name, "ok": true}, nil
}

func agyMCPAddArgs(name string, body object) ([]string, error) {
	command := strings.TrimSpace(stdio.Text(body["command"]))
	address := strings.TrimSpace(stdio.Text(body["url"]))
	if (command == "") == (address == "") {
		return nil, protocol.ErrInvalid
	}
	args := []string{"mcp", "add"}
	if address != "" {
		parsed, err := url.Parse(address)
		if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.User != nil {
			return nil, protocol.ErrInvalid
		}
		if body["type"] == "sse" {
			return nil, errors.New("Antigravity CLI 的远程 MCP 需要 HTTP 地址")
		}
		args = append(args, "--type", "http")
		if headers := stdio.Map(body["headers"]); len(headers) > 0 {
			keys := make([]string, 0, len(headers))
			for k := range headers {
				keys = append(keys, k)
			}
			slices.Sort(keys)
			for _, k := range keys {
				v, ok := headers[k].(string)
				if !ok || strings.TrimSpace(k) == "" || strings.ContainsAny(k, ":\r\n\x00") || strings.ContainsAny(v, "\r\n\x00") {
					return nil, protocol.ErrInvalid
				}
				args = append(args, "--header", strings.TrimSpace(k)+": "+v)
			}
		}
		args = append(args, name, address)
		return args, nil
	}
	if !stdio.Positional(command) {
		return nil, protocol.ErrInvalid
	}
	args = append(args, "--type", "stdio")
	if envMap := stdio.Map(body["env"]); len(envMap) > 0 {
		keys := make([]string, 0, len(envMap))
		for k := range envMap {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			v, ok := envMap[k].(string)
			if !ok || strings.TrimSpace(k) == "" || strings.ContainsAny(k, "=\r\n\x00") || strings.ContainsRune(v, 0) {
				return nil, protocol.ErrInvalid
			}
			args = append(args, "--env", k+"="+v)
		}
	}
	args = append(args, name, "--", command)
	for _, rawArg := range stdio.List(body["args"]) {
		arg, ok := rawArg.(string)
		if !ok || strings.ContainsRune(arg, 0) {
			return nil, protocol.ErrInvalid
		}
		args = append(args, arg)
	}
	return args, nil
}
