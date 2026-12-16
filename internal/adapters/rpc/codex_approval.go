package rpc

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// Codex sends each path twice, as an entry and in the legacy read/write
// arrays. Show it once, keeping complex or newer profiles intact for review.
func codexPermissionDetails(profile object) string {
	var simple struct {
		Network    struct{ Enabled bool }
		FileSystem struct {
			Read, Write []string
			Entries     []struct {
				Access string
				Path   struct{ Type, Path string }
			}
		}
	}
	raw, _ := json.MarshalIndent(profile, "", "  ")
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&simple) != nil {
		return string(raw)
	}
	var lines []string
	if simple.Network.Enabled {
		lines = append(lines, "允许网络访问")
	}
	labels := map[string]string{"read": "读取：", "write": "写入：", "deny": "禁止访问："}
	seen := map[string]bool{}
	add := func(access, path string) {
		line := labels[access] + path
		if !seen[line] {
			lines = append(lines, line)
			seen[line] = true
		}
	}
	fs := simple.FileSystem
	for _, entry := range fs.Entries {
		if labels[entry.Access] == "" || entry.Path.Type != "path" || entry.Path.Path == "" {
			return string(raw)
		}
		add(entry.Access, entry.Path.Path)
	}
	for _, path := range fs.Read {
		add("read", path)
	}
	for _, path := range fs.Write {
		add("write", path)
	}
	if len(lines) == 0 {
		return string(raw)
	}
	return strings.Join(lines, "\n")
}

func codexApprovalTitle(action string, params object, permissions object) string {
	lines := []string{action}
	if command := stdio.Text(params["command"]); command != "" {
		lines = append(lines, command)
	} else {
		for _, item := range stdio.List(params["commandActions"]) {
			if command := stdio.Text(stdio.Map(item)["command"]); command != "" {
				lines = append(lines, command)
			}
		}
	}
	if root := stdio.Text(params["grantRoot"]); root != "" {
		lines = append(lines, "请求在本会话中写入目录及其子目录："+root)
	}
	if cwd := stdio.Text(params["cwd"]); cwd != "" {
		lines = append(lines, "工作目录："+cwd)
	}
	if env := stdio.Text(params["environmentId"]); env != "" {
		lines = append(lines, "执行环境："+env)
	}
	if network := stdio.Map(params["networkApprovalContext"]); network != nil {
		lines = append(lines, "请求访问："+stdio.Text(network["protocol"])+"://"+stdio.Text(network["host"]))
	}
	if len(permissions) > 0 {
		lines = append(lines, codexPermissionDetails(permissions))
	}
	if reason := stdio.Text(params["reason"]); reason != "" {
		lines = append(lines, "原因："+reason)
	}
	return strings.Join(lines, "\n")
}

func validCodexPermissions(requested object) bool {
	for key, value := range requested {
		if key != "network" && key != "fileSystem" || value != nil && stdio.Map(value) == nil {
			return false
		}
	}
	fs := stdio.Map(requested["fileSystem"])
	return stdio.Map(requested["network"])["enabled"] == true || len(stdio.List(fs["read"])) > 0 ||
		len(stdio.List(fs["write"])) > 0 || len(stdio.List(fs["entries"])) > 0
}

func (connection *peer) codexPermissions(id any, params object) {
	if id == nil {
		return
	}
	requested := stdio.Map(params["permissions"])
	if !validCodexPermissions(requested) {
		_ = connection.reply(id, object{"permissions": object{}, "scope": "turn"})
		return
	}
	req := protocol.Interaction{
		Kind:    protocol.Permission,
		Title:   codexApprovalTitle("Codex 请求临时权限", params, requested),
		Options: []protocol.Option{{ID: "accept", Label: "仅允许本轮"}, {ID: "decline", Label: "拒绝"}},
	}
	connection.ask(id, req, func(answer protocol.Answer) error {
		granted := object{}
		if !answer.Cancelled && answer.OptionID == "accept" {
			granted = requested
		}
		return connection.reply(id, object{"permissions": granted, "scope": "turn"})
	})
}

func (connection *peer) codexApproval(id any, method string, params object) {
	action := "Codex 请求执行命令"
	accept, session := "仅允许本次", "本会话允许同类命令"
	if method == "item/fileChange/requestApproval" {
		action, session = "Codex 请求修改文件", "本会话允许修改相同文件"
		if stdio.Text(params["grantRoot"]) != "" {
			accept = "同意上述写入请求"
		}
	} else if params["kind"] == "writeStdin" {
		action = "Codex 请求向终端发送输入"
	}
	detail, record := connection.approval(stdio.Text(params["itemId"]))
	if detail != "" && stdio.Text(params["command"]) == "" {
		action += "\n" + detail
	}
	req := protocol.Interaction{Kind: protocol.Permission, Title: codexApprovalTitle(action, params, stdio.Map(params["additionalPermissions"]))}
	choices := stdio.List(params["availableDecisions"])
	if params["availableDecisions"] == nil {
		choices = []any{"accept", "decline", "cancel"}
	}
	// Persistent policy amendments are distinct structured decisions. Never
	// reinterpret them as a one-time or session approval.
	labels := map[string]string{
		"accept": accept, "acceptForSession": session,
		"decline": "拒绝并继续本轮", "cancel": "拒绝并停止本轮",
	}
	if params["kind"] == "humanCommand" {
		delete(labels, "acceptForSession")
	}
	offered := map[string]bool{}
	for _, choice := range choices {
		key := stdio.Text(choice)
		if label := labels[key]; label != "" && !offered[key] {
			req.Options = append(req.Options, protocol.Option{ID: key, Label: label})
			offered[key] = true
		}
	}
	fallback := "decline"
	if !offered["decline"] {
		fallback = "cancel"
		// Command approvals also accept a non-interrupting refusal, even
		// when the CLI only advertises cancellation as a negative choice.
		if method == "item/commandExecution/requestApproval" {
			req.Options = append(req.Options, protocol.Option{ID: "decline", Label: labels["decline"]})
			offered["decline"] = true
		} else if !offered["cancel"] {
			req.Options = append(req.Options, protocol.Option{ID: "cancel", Label: labels["cancel"]})
		}
	}
	connection.ask(id, req, func(answer protocol.Answer) error {
		decision := fallback
		if !answer.Cancelled && offered[answer.OptionID] {
			decision = answer.OptionID
		}
		record(decision == "decline", answer.Cancelled || decision == "cancel")
		return connection.reply(id, object{"decision": decision})
	})
}
