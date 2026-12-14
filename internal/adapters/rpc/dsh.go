package rpc

import (
	"context"
	"errors"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (connection *peer) openDSH(ctx context.Context, cwd string) error {
	params := object{"cwd": cwd, "mcpServers": []any{}}
	method := "session/new"
	if connection.id != "" {
		method = "session/resume"
		params["sessionId"] = connection.id
	}
	result, err := call(connection.client, ctx, method, params)
	if err != nil {
		return err
	}
	if method == "session/new" {
		connection.id = stdio.Text(result["sessionId"])
	}
	connection.setOptions(result)
	return nil
}

func (connection *peer) setOptions(result object) {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	options, ok := result["configOptions"].([]any)
	if !ok {
		return
	}
	connection.options = options
	connection.model, connection.effort = "", ""
	for _, raw := range connection.options {
		entry := stdio.Map(raw)
		switch entry["id"] {
		case "model":
			connection.model = stdio.Text(entry["currentValue"])
		case "reasoning_effort":
			connection.effort = stdio.Text(entry["currentValue"])
		}
	}
}

// ACP select options may be grouped by provider. The value itself is
// opaque (DSH currently encodes a JSON tuple), including any whitespace.
func selectOptions(entry object) []object {
	var out []object
	for _, v := range stdio.List(entry["options"]) {
		option := stdio.Map(v)
		if option["options"] != nil {
			out = append(out, selectOptions(option)...)
		} else if stdio.Text(option["value"]) != "" {
			out = append(out, option)
		}
	}
	return out
}

func (connection *peer) dshModels() capri.ModelCatalog {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	rows := []capri.CatalogModel{}
	var levels []string
	var options []capri.EffortOption
	for _, raw := range connection.options {
		entry := stdio.Map(raw)
		for _, option := range selectOptions(entry) {
			switch entry["id"] {
			case "model":
				rows = append(rows, capri.CatalogModel{ModelID: stdio.Text(option["value"]), Name: stdio.Text(option["name"]), Description: stdio.Text(option["description"])})
			case "reasoning_effort":
				levels = append(levels, stdio.Text(option["value"]))
				options = append(options, capri.EffortOption{Value: stdio.Text(option["value"]), Label: stdio.Text(option["name"])})
			}
		}
	}
	for i := range rows {
		// ACP only advertises the current selector. Re-read after switching.
		if rows[i].ModelID == connection.model {
			rows[i].ReasoningEfforts = levels
			rows[i].EffortOptions = options
			rows[i].SupportsReasoning = new(len(levels) > 0)
		}
	}
	return capri.ModelCatalog{SupportsImages: new(connection.images), AvailableModels: rows, CurrentModelID: connection.model, ReasoningEffort: connection.effort}
}

func (connection *peer) setDSHModel(ctx context.Context, model, effort string) error {
	if connection.dshModels().CurrentModelID == model && effort != "" {
		model = ""
	}
	for _, item := range [][2]string{{"model", model}, {"reasoning_effort", effort}} {
		if item[1] == "" {
			continue
		}
		result, err := call(connection.client, ctx, "session/set_config_option", object{"sessionId": connection.id, "configId": item[0], "value": item[1]})
		if err != nil {
			return err
		}
		connection.setOptions(result)
	}
	return nil
}

func (connection *peer) startDSH(prompt protocol.Prompt) error {
	for _, block := range prompt.Blocks {
		if block["type"] == "image" && !connection.images {
			return errors.New("DSH 未声明图片输入能力")
		}
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Hour)
		defer cancel()
		result, err := call(connection.client, ctx, "session/prompt", object{"sessionId": connection.id, "prompt": prompt.Blocks})
		event := protocol.Event{Type: protocol.Done}
		if err != nil {
			event = protocol.Event{Type: protocol.Failed, Text: err.Error()}
		} else if result["stopReason"] == "cancelled" {
			event.Type = protocol.Cancelled
		}
		event.TurnID = prompt.ID
		connection.sink.Emit(event)
	}()
	return nil
}

func (connection *peer) dshEvent(method string, params object, id any) bool {
	switch method {
	case "session/update":
		update := stdio.Map(params["update"])
		switch update["sessionUpdate"] {
		case "usage_update":
			used, hasUsed := update["used"].(float64)
			size, _ := update["size"].(float64)
			if hasUsed && used >= 0 {
				n := int64(used)
				connection.sink.Emit(protocol.Event{Type: protocol.Usage, Context: &capri.ContextUsage{Used: &n, Size: int64(size)}})
			}
		case "agent_message_chunk", "agent_thought_chunk":
			kind := protocol.Text
			if update["sessionUpdate"] == "agent_thought_chunk" {
				kind = protocol.Thought
			}
			connection.sink.Emit(protocol.Event{Type: kind, Text: stdio.Text(stdio.Map(update["content"])["text"])})
		case "tool_call", "tool_call_update":
			tool := &protocol.Tool{ID: stdio.Text(update["toolCallId"]), Kind: stdio.Text(update["kind"]), Title: stdio.Text(update["title"]), Status: stdio.Text(update["status"]), Extra: update}
			connection.sink.Emit(protocol.Event{Type: protocol.Kind(stdio.Text(update["sessionUpdate"])), Tool: tool})
		case "config_option_update":
			connection.setOptions(update)
			data := connection.dshModels()
			connection.sink.Emit(protocol.Event{Type: protocol.Model, Model: data.CurrentModelID})
		}
	case "session/request_permission":
		title := stdio.Text(stdio.Map(params["toolCall"])["title"])
		if title == "" {
			title = "DSH 请求执行工具"
		}
		req := protocol.Interaction{Kind: protocol.Permission, Title: title}
		for _, raw := range stdio.List(params["options"]) {
			item := stdio.Map(raw)
			req.Options = append(req.Options, protocol.Option{ID: stdio.Text(item["optionId"]), Label: stdio.Text(item["name"])})
		}
		connection.sink.Ask(req, func(answer protocol.Answer) error {
			outcome := object{"outcome": "cancelled"}
			if !answer.Cancelled && answer.OptionID != "" {
				outcome = object{"outcome": "selected", "optionId": answer.OptionID}
			}
			return connection.reply(id, object{"outcome": outcome})
		})
	default:
		return false
	}
	return true
}
