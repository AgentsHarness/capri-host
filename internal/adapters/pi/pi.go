package pi

import (
	"cmp"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type object = map[string]any

type Driver struct {
	Bin string
	*stdio.LaunchPath
	Env               []string
	SessionsDir       string
	ApprovalExtension string
}

func (driver Driver) Executable() string {
	return driver.PathOr(driver.Bin)
}

func (Driver) IdleLimits() (int, time.Duration) { return 2, 2 * time.Minute }

func (driver Driver) Info() capri.RuntimeInfo {
	info := capri.RuntimeInfo{ID: "pi", Name: "Pi", Available: driver.Bin != "", Capabilities: map[string]bool{
		capri.ModelCatalogCap: true, capri.ClientResponseCap: true, capri.FileReferences: true, capri.SessionInfo: true, capri.SessionStats: true,
		capri.Images: true, capri.ModelSwitch: true, capri.ReasoningEffort: true, capri.Steer: true, capri.FollowUp: true, capri.Permissions: driver.ApprovalExtension != "",
		capri.ContextUsageCap: true, capri.SessionUsage: true, capri.ModelPreview: true,
		capri.Commands: true, capri.Shell: true, capri.LiteralSlashPadding: true, capri.ModelPreference: true, capri.Compact: true, capri.Clone: true, capri.Fork: true,
		capri.BranchTree: true, capri.HostQueue: true, capri.QueueEdit: true, capri.QueueClear: true,
		capri.QueueRemove: true, capri.QueueReorder: true, capri.QueueInterject: true,
		capri.NativeDirectDelete:    true,
		capri.CatalogMcp:            true,
		capri.CatalogMcpManage:      true,
		capri.CatalogMcpToggleTool:  true,
		capri.CatalogPlugins:        true,
		capri.CatalogPluginsManage:  true,
		capri.CatalogPluginsToggle:  true,
		capri.CatalogSkills:         true,
		capri.CatalogSkillsManage:   true,
		capri.CatalogChanges:        true,
		capri.CatalogWorkspaceWrite: true,
		capri.SkillColonPrefix:      true,
	}}
	for _, route := range management {
		info.Capabilities[route.grant] = true
	}
	return info
}

type peer struct {
	*stdio.Client
	nativeID         string
	shell            bashStream
	sink             protocol.Sink
	userStarted      bool
	lastUser         bool
	streamStartMs    int64
	pendingThoughtID string
	batchMode        atomic.Bool
	streaming        atomic.Bool
	retrying         atomic.Bool
	seenUsage        map[string]bool
	pendingSteers    int
	pendingFollowUps int
	outcome          protocol.Event
	approvalReady    chan struct{}
	tools            toolCalls
	control          controller
	display          display
}

func (driver Driver) Open(ctx context.Context, record protocol.OpenOptions, sink protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	args := []string{"--mode", "rpc"}
	if record.NativeID == "" {
		record.NativeID = record.ID
	}
	if record.File != "" {
		if _, err := os.Stat(record.File); err == nil {
			args = append(args, "--session", record.File)
		} else if !errors.Is(err, os.ErrNotExist) || record.RequireFile {
			return nil, protocol.OpenResult{}, errors.New("找不到原 Pi 会话文件，已停止恢复以免丢失上下文")
		}
	}
	if len(args) == 2 {
		args = append(args, "--session-id", record.NativeID)
	}
	if record.Model != "" {
		args = append(args, "--model", record.Model)
	}
	if record.Effort != "" {
		args = append(args, "--thinking", record.Effort)
	}
	connection := &peer{sink: sink, nativeID: record.NativeID, tools: toolCalls{cwd: record.Cwd}}
	if driver.ApprovalExtension != "" {
		if !filepath.IsAbs(driver.ApprovalExtension) {
			return nil, protocol.OpenResult{}, errors.New("Pi 审批扩展需要绝对路径")
		}
		if info, err := os.Stat(driver.ApprovalExtension); err != nil || !info.Mode().IsRegular() {
			return nil, protocol.OpenResult{}, errors.New("找不到 Pi 审批扩展，已停止启动")
		}
		args = append(args, "--extension", driver.ApprovalExtension)
		connection.approvalReady = make(chan struct{}, 1)
	}
	extension, remove, err := controlExtension()
	if err != nil {
		return nil, protocol.OpenResult{}, err
	}
	args = append(args, "--extension", extension)
	client, err := stdio.Spawn(driver.Executable(), record.Cwd, driver.Env, args, connection.receive)
	if err != nil {
		remove()
		return nil, protocol.OpenResult{}, err
	}
	// Pi re-reads extension files on a hot reload.
	go func() { <-client.Done(); remove() }()
	connection.Client = client
	state, err := client.Call(ctx, object{"type": "get_state"})
	if err != nil {
		client.Close()
		return nil, protocol.OpenResult{}, err
	}
	if state["sessionId"] != record.NativeID {
		client.Close()
		return nil, protocol.OpenResult{}, errors.New("Pi 返回了不同的会话 ID，请检查版本是否支持 --session-id")
	}
	connection.batchMode.Store(state["followUpMode"] == "all")
	if connection.approvalReady != nil {
		select {
		case <-connection.approvalReady:
		case <-time.After(2 * time.Second):
			client.Close()
			return nil, protocol.OpenResult{}, errors.New("Pi 审批扩展未就绪，已停止启动")
		case <-ctx.Done():
			client.Close()
			return nil, protocol.OpenResult{}, ctx.Err()
		}
	}
	model := stdio.Map(state["model"])
	effort := stdio.Text(state["thinkingLevel"])
	if model["reasoning"] == false {
		effort = ""
	}
	return connection, protocol.OpenResult{NativeID: record.NativeID, File: stdio.Text(state["sessionFile"]),
		Model: modelID(model), API: stdio.Text(model["api"]), WindowSize: count(model["contextWindow"]),
		Effort: effort}, nil
}

func modelID(model object) string {
	provider, id := stdio.Text(model["provider"]), stdio.Text(model["id"])
	if id == "" || provider == "" || id == "unknown" {
		return ""
	}
	return provider + "/" + id
}

func (connection *peer) Models(ctx context.Context) (capri.ModelCatalog, error) {
	state, err := connection.Call(ctx, object{"type": "get_state"})
	if err != nil {
		return capri.ModelCatalog{}, err
	}
	raw, err := connection.Call(ctx, object{"type": "get_available_models"})
	if err != nil {
		return capri.ModelCatalog{}, err
	}
	levels, err := connection.Call(ctx, object{"type": "get_available_thinking_levels"})
	if err != nil {
		return capri.ModelCatalog{}, err
	}
	return modelCatalog(state, raw, levels), nil
}

// Match Pi's getSupportedThinkingLevels for models other than the active one.
// RPC accepts Pi level names, not the provider values in thinkingLevelMap.
func thinkingLevels(mapping object) []string {
	var levels []string
	for _, level := range []string{"off", "minimal", "low", "medium", "high", "xhigh", "max"} {
		mapped, present := mapping[level]
		if present && mapped == nil {
			continue
		}
		if !present && (level == "xhigh" || level == "max") {
			continue
		}
		levels = append(levels, level)
	}
	return levels
}

func modelCatalog(state, raw, levels object) capri.ModelCatalog {
	current := modelID(stdio.Map(state["model"]))
	models := []capri.CatalogModel{}
	for _, value := range stdio.List(raw["models"]) {
		model := stdio.Map(value)
		id := modelID(model)
		if id == "" {
			continue
		}
		item := capri.CatalogModel{ModelID: id, Name: stdio.Text(model["name"]), ContextWindow: count(model["contextWindow"])}
		if input, ok := model["input"].([]any); ok {
			item.SupportsImages = new(slices.Contains(input, any("image")))
		}
		if supported, ok := model["reasoning"].(bool); ok {
			item.SupportsReasoning = &supported
		}
		if model["reasoning"] == true {
			if id != current {
				item.ReasoningEfforts = thinkingLevels(stdio.Map(model["thinkingLevelMap"]))
			} else {
				for _, level := range stdio.List(levels["levels"]) {
					if value := stdio.Text(level); value != "" {
						item.ReasoningEfforts = append(item.ReasoningEfforts, value)
					}
				}
			}
		}
		models = append(models, item)
	}
	effort := stdio.Text(state["thinkingLevel"])
	for _, item := range models {
		if item.ModelID == current && item.SupportsReasoning != nil && !*item.SupportsReasoning {
			effort = ""
		}
	}
	return capri.ModelCatalog{CurrentModelID: current, AvailableModels: models, ReasoningEffort: effort}
}

func (connection *peer) SetModel(ctx context.Context, model, effort string) error {
	provider, id, ok := strings.Cut(model, "/")
	if !ok || provider == "" || id == "" {
		return errors.New("Pi 模型需要 provider/modelId")
	}
	selected, err := connection.Call(ctx, object{"type": "set_model", "provider": provider, "modelId": id})
	if err != nil {
		return err
	}
	connection.sink.Emit(protocol.Event{Type: protocol.Model, Model: model, API: stdio.Text(selected["api"]), Context: &capri.ContextUsage{Size: count(selected["contextWindow"])}})
	if effort != "" {
		_, err := connection.Call(ctx, object{"type": "set_thinking_level", "level": effort})
		return err
	}
	return nil
}

func (connection *peer) Start(ctx context.Context, prompt protocol.Prompt) error {
	if cmd, shell := prompt.ShellCommand(); shell {
		if cmd == "" || prompt.Behavior != "" {
			return protocol.ErrInvalid
		}
		return connection.startBash(ctx, prompt.ID, cmd)
	}
	if connection.shell.running() {
		return protocol.ErrBusy
	}
	command, err := promptCommand(prompt)
	if err != nil {
		return err
	}
	// Pi replies to extension commands only after interactive dialogs finish.
	if prompt.Behavior == "" && strings.HasPrefix(stdio.Text(command["message"]), "/") {
		wait, err := connection.BeginCall(ctx, command)
		if err != nil {
			return err
		}
		go func() {
			result, err := wait(context.Background())
			if err != nil {
				connection.sink.Emit(protocol.FailedTurn(prompt.ID, err))
			} else if result["disposition"] == "handled" {
				connection.sink.Emit(protocol.Event{Type: protocol.Done, TurnID: prompt.ID})
			}
		}()
		return nil
	}
	result, err := connection.Call(ctx, command)
	if err == nil && result["disposition"] == "handled" && prompt.Behavior == "" {
		connection.sink.Emit(protocol.Event{Type: protocol.Done})
	}
	return err
}

func (connection *peer) Cancel(ctx context.Context) error {
	command := "abort"
	if connection.shell.running() {
		command = "abort_bash"
	}
	_, err := connection.Call(ctx, object{"type": command})
	return err
}

func thoughtSpan(raw object) protocol.ThoughtSpan {
	span := protocol.ThoughtSpan{ID: stdio.Text(raw["id"]), StartMs: count(raw["startMs"])}
	if end := count(raw["endMs"]); span.StartMs > 0 && end > span.StartMs {
		span.EndMs = end
	}
	return span
}

// A provider can skip thinking_end. Only complete a block that actually
// streamed and hasn't already been closed by an earlier update.
func (connection *peer) finishPendingThought(raw object) {
	span := thoughtSpan(raw)
	if span.ID == "" || span.ID != connection.pendingThoughtID || span.EndMs == 0 {
		return
	}
	connection.pendingThoughtID = ""
	connection.sink.Emit(protocol.Event{Type: protocol.Thought, Thought: span, StreamStartMs: connection.streamStartMs})
}

func (connection *peer) receive(client *stdio.Client, frame object) {
	emit := connection.sink.Emit
	message := stdio.Map(frame["message"])
	switch frame["type"] {
	case "auto_retry_start":
		connection.retrying.Store(true)
		emit(protocol.Event{Type: protocol.RetryStatus, Retrying: true})
	case "auto_retry_end", "agent_start":
		// abort_retry only applies to the backoff wait. A new inference
		// attempt can begin before Pi reports the final retry outcome.
		if connection.retrying.Swap(false) {
			emit(protocol.Event{Type: protocol.RetryStatus})
		}
		if frame["type"] == "agent_start" {
			connection.streaming.Store(true)
		}
	case "bash_execution_update":
		connection.bashDelta(frame)
	case "queue_update":
		// Pi removes queued steers before normalizing images and emitting
		// message_start. A delayed delivery must not pop a newer row.
		n := len(stdio.List(frame["steering"]))
		if n < connection.pendingSteers {
			emit(protocol.Event{Type: protocol.SteerDrained, Drained: connection.pendingSteers - n})
		}
		connection.pendingSteers = n
		followUps := len(stdio.List(frame["followUp"]))
		if followUps < connection.pendingFollowUps && connection.batchMode.Load() {
			emit(protocol.Event{Type: protocol.FollowUpDrained, Drained: connection.pendingFollowUps - followUps})
		}
		connection.pendingFollowUps = followUps
	case "message_start":
		if message["role"] == "user" {
			if connection.userStarted {
				emit(protocol.Event{Type: protocol.Dequeue, Steered: deliveredBlocks(message), BatchMember: connection.lastUser})
			}
			connection.userStarted = true
		} else if message["role"] == "assistant" {
			connection.pendingThoughtID = ""
			connection.streamStartMs = cmp.Or(count(message["timestamp"]), time.Now().UnixMilli())
		}
		connection.lastUser = message["role"] == "user"
	case "message_update":
		delta := stdio.Map(frame["assistantMessageEvent"])
		if end := stdio.Map(delta["capriThoughtEnd"]); end != nil {
			connection.finishPendingThought(end)
		}
		text := stdio.Text(delta["delta"])
		switch delta["type"] {
		case "start", "thinking_start", "text_start", "toolcall_start":
			if connection.streamStartMs == 0 {
				connection.streamStartMs = time.Now().UnixMilli()
			}
		case "text_delta":
			if text != "" {
				if connection.streamStartMs == 0 {
					connection.streamStartMs = time.Now().UnixMilli()
				}
				emit(protocol.Event{Type: protocol.Text, Text: text, StreamStartMs: connection.streamStartMs})
			}
		case "thinking_delta", "thinking_end":
			raw := stdio.Map(delta["capriThought"])
			if raw["redacted"] == true {
				return
			}
			span := thoughtSpan(raw)
			if delta["type"] == "thinking_end" && raw != nil && raw["streamed"] != true {
				text = stdio.Text(delta["content"])
			}
			if connection.streamStartMs == 0 && text != "" {
				connection.streamStartMs = cmp.Or(span.StartMs, time.Now().UnixMilli())
			}
			if text != "" || raw["streamed"] == true && span.ID != "" && span.EndMs > 0 {
				if delta["type"] == "thinking_delta" {
					connection.pendingThoughtID = span.ID
				} else if span.ID == connection.pendingThoughtID {
					connection.pendingThoughtID = ""
				}
				emit(protocol.Event{Type: protocol.Thought, Text: text, Thought: span, StreamStartMs: connection.streamStartMs})
			}
		case "toolcall_delta":
			if text != "" {
				if connection.streamStartMs == 0 {
					connection.streamStartMs = time.Now().UnixMilli()
				}
				emit(protocol.Event{Type: protocol.StreamDelta, Text: text, StreamStartMs: connection.streamStartMs})
			}
		}
	case "message_end":
		if message["role"] == "assistant" {
			if connection.pendingThoughtID != "" {
				for _, raw := range stdio.Map(message["capriThoughtSpans"]) {
					connection.finishPendingThought(stdio.Map(raw))
				}
				connection.pendingThoughtID = ""
			}
			connection.streamStartMs = 0
		}
		if (message["role"] == "assistant" || message["role"] == "toolResult") && stdio.Map(message["usage"]) != nil {
			// An ID identifies one message. Equal token counts alone do not.
			if id := stdio.Text(message["id"]); id != "" {
				if connection.seenUsage[id] {
					return
				}
				if connection.seenUsage == nil {
					connection.seenUsage = make(map[string]bool)
				}
				connection.seenUsage[id] = true
			}
			usage := usageOf(message)
			event := protocol.Event{Type: protocol.Usage, Usage: &usage, Model: messageModel(message)}
			if used := contextTokens(message); message["role"] == "assistant" && used != nil {
				event.Context = &capri.ContextUsage{Used: used}
			}
			emit(event)
		}
		if message["role"] == "assistant" {
			connection.outcome = protocol.Event{Type: protocol.Done}
			switch message["stopReason"] {
			case "error":
				connection.outcome = protocol.Event{Type: protocol.Failed, Text: stdio.Text(message["errorMessage"])}
				if connection.outcome.Text == "" {
					connection.outcome.Text = "Pi 生成失败"
				}
			case "aborted":
				connection.outcome = protocol.Event{Type: protocol.Cancelled}
			}
		}
	case "compaction_start", "compaction_end", "auto_compaction_start", "auto_compaction_end":
		emit(compactionEvent(frame))
	case "tool_execution_start", "tool_execution_update", "tool_execution_end":
		if frame["type"] == "tool_execution_start" {
			connection.streamStartMs = 0
		}
		if event := connection.tools.event(frame, time.Now()); event.Tool != nil {
			emit(event)
		}
	case "agent_settled":
		connection.retrying.Store(false)
		connection.streaming.Store(false)
		connection.lastUser = false
		connection.streamStartMs = 0
		connection.pendingThoughtID = ""
		clear(connection.tools.active)
		clear(connection.seenUsage)
		event := connection.outcome
		if frame["aborted"] == true {
			event = protocol.Event{Type: protocol.Cancelled}
		}
		if event.Type == "" {
			event.Type = protocol.Done
		}
		connection.outcome = protocol.Event{}
		connection.userStarted = false
		emit(event)
	case "extension_ui_request":
		if connection.receiveControl(client, frame) {
			return
		}
		if frame["method"] == "setStatus" && frame["statusKey"] == "capri-approval" && frame["statusText"] == "ready" {
			select {
			case connection.approvalReady <- struct{}{}:
			default:
			}
			return
		}
		if connection.display.update(frame) {
			return
		}
		if frame["method"] == "notify" {
			emit(protocol.Event{Type: protocol.Notice, Text: stdio.Text(frame["message"])})
			return
		}
		handleDialog(client, frame, connection.sink)
	}
}

func handleDialog(client *stdio.Client, frame object, sink protocol.Sink) {
	title := stdio.Text(frame["title"])
	if message := stdio.Text(frame["message"]); message != "" {
		title += "\n" + message
	}
	req := protocol.Interaction{Kind: protocol.Question, Title: title, NativeID: stdio.Text(frame["id"])}
	timeout, _ := frame["timeout"].(float64)
	req.Timeout = time.Duration(min(max(timeout, 0), 86400000)) * time.Millisecond
	switch frame["method"] {
	case "select":
		for _, option := range stdio.List(frame["options"]) {
			label := stdio.Text(option)
			req.Options = append(req.Options, protocol.Option{ID: label, Label: label})
		}
	case "confirm":
		req.Kind = protocol.Permission
		req.Options = []protocol.Option{{ID: "confirm", Label: "确认"}, {ID: "decline", Label: "拒绝"}}
	case "input", "editor":
		req.Kind, req.AllowInput = protocol.Input, true
		req.Multiline = frame["method"] == "editor"
		req.Prefill, req.Placeholder = stdio.Text(frame["prefill"]), stdio.Text(frame["placeholder"])
	case "setStatus", "setWidget", "setTitle", "set_editor_text", "setEditorText", "setWorkingMessage", "setWorkingIndicator", "setToolsExpanded", "setHiddenThinking":
		return
	default:
		if frame["id"] == nil {
			return
		}
		req.Kind = "unsupported"
	}
	sink.Ask(req, func(answer protocol.Answer) error {
		reply := object{"type": "extension_ui_response", "id": frame["id"]}
		if answer.Cancelled {
			reply["cancelled"] = true
		} else if frame["method"] == "confirm" {
			reply["confirmed"] = answer.OptionID == "confirm"
		} else {
			reply["value"] = answer.Value
		}
		return client.Send(reply)
	})
}
