package rpc

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Accessed under peer.mu, including from the asynchronous notification reader.
type codexState struct {
	plan           *bool
	planItem       string
	reviewRoot     string
	reviewStarting bool
	completedTurn  string
	totalTokens    int64
	window         *capri.ContextUsage
	compact        *codexCompaction
	goal           *codexGoalRun
	autoCompact    *protocol.Compaction
}

func (connection *peer) openCodex(ctx context.Context, cwd string) error {
	method := "thread/start"
	params := object{"cwd": cwd, "approvalPolicy": "on-request", "sandbox": connection.permission}
	if connection.permission == "danger-full-access" {
		params["approvalPolicy"] = "never"
	}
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
	// Older indexes may only have the native collaboration mode. A newer
	// Host selection takes precedence, including an explicit return to Default.
	if connection.codex.plan == nil && stdio.Map(result["collaborationMode"])["mode"] == "plan" {
		connection.codex.plan = new(true)
	}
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
	var defaultModel string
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
			if model["isDefault"] == true {
				defaultModel = row.ModelID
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
	current := connection.model
	if current == "" {
		current = defaultModel
	}
	return capri.ModelCatalog{CurrentModelID: current, AvailableModels: rows, ReasoningEffort: connection.effort}, nil
}

func (connection *peer) codexInput(ctx context.Context, prompt protocol.Prompt) ([]object, error) {
	var input []object
	for _, block := range prompt.Blocks {
		switch block["type"] {
		case "text":
			input = append(input, object{"type": "text", "text": block["text"]})
		case "image":
			input = append(input, object{"type": "image", "url": "data:" + stdio.Text(block["mimeType"]) + ";base64," + stdio.Text(block["data"])})
		case "skill":
			skill, err := connection.codexSkillInput(ctx, block)
			if err != nil {
				return nil, err
			}
			input = append(input, skill)
		default:
			return nil, fmt.Errorf("%w：Codex 仅接受文本、图片和技能", protocol.ErrInvalid)
		}
	}
	return input, nil
}

func (connection *peer) steerCodex(ctx context.Context, prompt protocol.Prompt) error {
	connection.mu.Lock()
	turn := connection.turn
	compacting := connection.codex.compact != nil
	connection.mu.Unlock()
	if turn == "" || compacting {
		return protocol.ErrConflict
	}
	input, err := connection.codexInput(ctx, prompt)
	if err != nil {
		return fmt.Errorf("%w: %v", protocol.ErrInvalid, err)
	}
	result, err := call(connection.client, ctx, "turn/steer", object{
		"threadId": connection.id, "expectedTurnId": turn, "input": input, "clientUserMessageId": prompt.ID,
	})
	if err != nil {
		return steerError(err)
	}
	if result["turnId"] != turn {
		return errors.New("Codex 未确认原回合的引导消息")
	}
	connection.sink.Emit(protocol.Event{Type: protocol.Dequeue, Steered: prompt.Blocks})
	return nil
}

func (connection *peer) codexTurnSettings() (object, error) {
	params := object{"threadId": connection.id}
	connection.mu.Lock()
	defer connection.mu.Unlock()
	if connection.codex.compact != nil || connection.codex.goal != nil {
		return nil, protocol.ErrBusy
	}
	connection.codex.completedTurn = ""
	codexTurnPolicy(params, connection.permission)
	if connection.model != "" {
		params["model"] = connection.model
	}
	if connection.effort != "" {
		params["effort"] = connection.effort
	}
	if plan := connection.codex.plan; plan != nil {
		mode := "default"
		if *plan {
			mode = "plan"
		}
		// The native collaboration preset supersedes top-level model and
		// effort. Null developer instructions select Codex's built-in prompt.
		params["collaborationMode"] = object{"mode": mode, "settings": object{
			"model": connection.model, "reasoning_effort": params["effort"], "developer_instructions": nil,
		}}
	}
	return params, nil
}

func (connection *peer) startCodex(ctx context.Context, prompt protocol.Prompt) error {
	switch prompt.Behavior {
	case capri.Steer:
		return connection.steerCodex(ctx, prompt)
	case "":
		if len(prompt.Blocks) > 0 && prompt.Blocks[0]["type"] == "text" {
			line := stdio.Text(prompt.Blocks[0]["text"])
			if isCodexGoal(line) {
				if len(prompt.Blocks) != 1 {
					return fmt.Errorf("%w：Codex /goal 仅接受文本", protocol.ErrInvalid)
				}
				text, running, err := connection.codexGoal(ctx, line)
				if err != nil {
					return err
				}
				connection.sink.Emit(protocol.Event{Type: protocol.Text, Text: text})
				if !running {
					connection.sink.Emit(protocol.Event{Type: protocol.Done})
				}
				return nil
			}
		}
	default:
		return protocol.ErrUnsupported
	}
	if handled, err := connection.startCodexReview(ctx, prompt); handled {
		return err
	}
	input, err := connection.codexInput(ctx, prompt)
	if err != nil {
		return err
	}
	params, err := connection.codexTurnSettings()
	if err != nil {
		return err
	}
	params["input"] = input
	result, err := call(connection.client, ctx, "turn/start", params)
	if err != nil {
		return err
	}
	turn := stdio.Text(stdio.Map(result["turn"])["id"])
	connection.mu.Lock()
	// A very short turn may have completed before this goroutine resumed.
	if turn != connection.codex.completedTurn {
		connection.turn = turn
	}
	connection.mu.Unlock()
	return nil
}

func (connection *peer) codexEvent(method string, params object, id any) bool {
	switch method {
	case "thread/goal/updated", "thread/goal/cleared":
		// A goal can settle just after its final turn/completed. Re-read
		// the authoritative state rather than trusting the notification.
		connection.mu.Lock()
		if run := connection.codex.goal; run != nil && params["threadId"] == connection.id {
			run.signal()
		}
		connection.mu.Unlock()
	case "model/rerouted":
		if model := stdio.Text(params["toModel"]); model != "" {
			connection.mu.Lock()
			connection.model, connection.effort = model, ""
			connection.mu.Unlock()
			connection.sink.Emit(protocol.Event{Type: protocol.Model, Model: model})
		}
	case "thread/tokenUsage/updated":
		connection.codexUsage(params)
	case "item/plan/delta":
		if delta := stdio.Text(params["delta"]); delta != "" {
			connection.mu.Lock()
			connection.codex.planItem = stdio.Text(params["itemId"])
			connection.mu.Unlock()
			connection.sink.Emit(protocol.Event{Type: protocol.Text, Text: delta})
		}
	case "item/agentMessage/delta":
		connection.sink.Emit(protocol.Event{Type: protocol.Text, Text: stdio.Text(params["delta"])})
	case "item/reasoning/summaryTextDelta":
		connection.sink.Emit(protocol.Event{Type: protocol.Thought, Text: stdio.Text(params["delta"])})
	case "error":
		connection.codexReviewError(params)
	case "turn/started":
		connection.codexReviewTurnStarted(stdio.Map(params["turn"]))
	case "turn/completed":
		connection.codexReviewTurnCompleted(stdio.Map(params["turn"]))
	case "item/started", "item/completed":
		item := stdio.Map(params["item"])
		if item["type"] == "exitedReviewMode" && method == "item/completed" {
			connection.codexReviewExited(item)
			return true
		}
		if item["type"] == "contextCompaction" {
			connection.codexCompactionItem(method, stdio.Text(params["turnId"]))
			return true
		}
		if item["type"] == "plan" && method == "item/completed" {
			connection.mu.Lock()
			streamed := connection.codex.planItem != "" && connection.codex.planItem == item["id"]
			connection.mu.Unlock()
			if text := stdio.Text(item["text"]); !streamed && text != "" {
				connection.sink.Emit(protocol.Event{Type: protocol.Text, Text: text})
			}
			return true
		}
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
		connection.codexApproval(id, method, params)
	case "item/permissions/requestApproval":
		connection.codexPermissions(id, params)
	case "item/tool/requestUserInput":
		connection.codexQuestions(id, params)
	case "serverRequest/resolved":
		connection.withdrawInteraction(params["requestId"])
	default:
		return false
	}
	return true
}
