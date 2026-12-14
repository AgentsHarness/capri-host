package rpc

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (connection *peer) openCodex(ctx context.Context, cwd string) error {
	method := "thread/start"
	params := object{"cwd": cwd, "approvalPolicy": "on-request", "sandbox": "workspace-write"}
	if connection.id != "" {
		method = "thread/resume"
		params["threadId"] = connection.id
		params["excludeTurns"] = true
	}
	result, err := call(connection.client, ctx, method, params)
	if err != nil {
		return err
	}
	connection.id = stdio.Text(stdio.Map(result["thread"])["id"])
	// Preserve a pending next-turn override across idle eviction. An empty
	// effort on that override must not inherit another model's handshake.
	if connection.model == "" {
		connection.model = stdio.Text(result["model"])
		connection.effort = stdio.Text(result["reasoningEffort"])
	}
	return nil
}

func (connection *peer) codexModels(ctx context.Context) (capri.ModelCatalog, error) {
	rows := []capri.CatalogModel{}
	params := object{}
	seen := map[string]bool{}
	for {
		raw, err := call(connection.client, ctx, "model/list", params)
		if err != nil {
			return capri.ModelCatalog{}, err
		}
		for _, value := range stdio.List(raw["data"]) {
			model := stdio.Map(value)
			if model["hidden"] == true {
				continue
			}
			row := capri.CatalogModel{
				ModelID: stdio.Text(model["model"]), Name: stdio.Text(model["displayName"]),
				Description: stdio.Text(model["description"]), DefaultEffort: stdio.Text(model["defaultReasoningEffort"]),
			}
			if row.ModelID == "" {
				row.ModelID = stdio.Text(model["id"])
			}
			if n, ok := model["contextWindow"].(float64); ok {
				row.ContextWindow = int64(n)
			}
			if inputs, ok := model["inputModalities"].([]any); ok {
				row.SupportsImages = new(slices.Contains(inputs, any("image")))
			}
			if levels, ok := model["supportedReasoningEfforts"].([]any); ok {
				for _, entry := range levels {
					level := stdio.Text(stdio.Map(entry)["reasoningEffort"])
					if level != "" {
						row.ReasoningEfforts = append(row.ReasoningEfforts, level)
					}
				}
				row.SupportsReasoning = new(len(row.ReasoningEfforts) > 0)
			}
			rows = append(rows, row)
		}
		next := stdio.Text(raw["nextCursor"])
		if next == "" {
			break
		}
		if seen[next] {
			return capri.ModelCatalog{}, errors.New("模型列表游标重复")
		}
		seen[next] = true
		params["cursor"] = next
	}
	connection.mu.Lock()
	defer connection.mu.Unlock()
	return capri.ModelCatalog{CurrentModelID: connection.model, AvailableModels: rows, ReasoningEffort: connection.effort}, nil
}

func (connection *peer) startCodex(ctx context.Context, prompt protocol.Prompt) error {
	var input []object
	for _, block := range prompt.Blocks {
		switch block["type"] {
		case "text":
			input = append(input, object{"type": "text", "text": block["text"]})
		case "image":
			input = append(input, object{"type": "image", "url": "data:" + stdio.Text(block["mimeType"]) + ";base64," + stdio.Text(block["data"])})
		default:
			return errors.New("Codex 仅接受文本和图片")
		}
	}
	params := object{"threadId": connection.id, "input": input}
	connection.mu.Lock()
	if connection.model != "" {
		params["model"] = connection.model
	}
	if connection.effort != "" {
		params["effort"] = connection.effort
	}
	connection.mu.Unlock()
	result, err := call(connection.client, ctx, "turn/start", params)
	if err != nil {
		return err
	}
	connection.mu.Lock()
	connection.turn = stdio.Text(stdio.Map(result["turn"])["id"])
	connection.mu.Unlock()
	return nil
}

func (connection *peer) codexEvent(method string, params object, id any) bool {
	switch method {
	case "model/rerouted":
		if model := stdio.Text(params["toModel"]); model != "" {
			connection.mu.Lock()
			connection.model, connection.effort = model, ""
			connection.mu.Unlock()
			connection.sink.Emit(protocol.Event{Type: protocol.Model, Model: model})
		}
	case "item/agentMessage/delta":
		connection.sink.Emit(protocol.Event{Type: protocol.Text, Text: stdio.Text(params["delta"])})
	case "item/reasoning/summaryTextDelta":
		connection.sink.Emit(protocol.Event{Type: protocol.Thought, Text: stdio.Text(params["delta"])})
	case "turn/completed":
		turn := stdio.Map(params["turn"])
		event := protocol.Event{Type: protocol.Done}
		switch turn["status"] {
		case "interrupted":
			event.Type = protocol.Cancelled
		case "failed":
			event.Type = protocol.Failed
			event.Text = stdio.Text(stdio.Map(turn["error"])["message"])
			if event.Text == "" {
				event.Text = "Codex 执行失败"
			}
		}
		connection.sink.Emit(event)
	case "item/started", "item/completed":
		item := stdio.Map(params["item"])
		kind := map[string]string{"commandExecution": "execute", "fileChange": "edit", "mcpToolCall": "other", "webSearch": "search", "dynamicToolCall": "other"}[stdio.Text(item["type"])]
		if kind == "" {
			return true
		}
		title := stdio.Text(item["command"])
		if title == "" {
			title = stdio.Text(item["type"])
		}
		tool := &protocol.Tool{ID: stdio.Text(item["id"]), Kind: kind, Title: title, Status: "in_progress"}
		event := protocol.Event{Type: protocol.ToolCall, Tool: tool}
		if method == "item/completed" {
			event.Type = protocol.ToolUpdate
			tool.Status = "completed"
			if item["status"] == "failed" || item["status"] == "declined" {
				tool.Status = "failed"
			}
			tool.RawOutput = item["aggregatedOutput"]
		}
		connection.sink.Emit(event)
	case "item/commandExecution/requestApproval", "item/fileChange/requestApproval":
		title := strings.TrimSpace(stdio.Text(params["command"]) + "\n" + stdio.Text(params["reason"]))
		if title == "" {
			title = "Codex 请求修改工作区文件"
		}
		req := protocol.Interaction{Kind: protocol.Permission, Title: title, Options: []protocol.Option{{ID: "accept", Label: "仅允许本次"}, {ID: "decline", Label: "拒绝"}}}
		connection.sink.Ask(req, func(answer protocol.Answer) error {
			decision := "decline"
			if !answer.Cancelled && answer.OptionID == "accept" {
				decision = "accept"
			}
			return connection.reply(id, object{"decision": decision})
		})
	case "item/permissions/requestApproval":
		_ = connection.reply(id, object{"permissions": object{}, "scope": "turn"})
	case "item/tool/requestUserInput":
		questions := stdio.List(params["questions"])
		if len(questions) != 1 {
			return false
		}
		question := stdio.Map(questions[0])
		req := protocol.Interaction{Kind: protocol.Question, Title: stdio.Text(question["question"]), AllowInput: true}
		for _, option := range stdio.List(question["options"]) {
			label := stdio.Text(stdio.Map(option)["label"])
			req.Options = append(req.Options, protocol.Option{ID: label, Label: label})
		}
		connection.sink.Ask(req, func(answer protocol.Answer) error {
			answers := object{}
			if !answer.Cancelled {
				answers[stdio.Text(question["id"])] = object{"answers": []string{answer.Value}}
			}
			return connection.reply(id, object{"answers": answers})
		})
	default:
		return false
	}
	return true
}
