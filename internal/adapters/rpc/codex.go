package rpc

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Accessed under peer.mu, including from the asynchronous notification reader.
type codexState struct {
	modelProvider  string
	fast           *bool
	plan           *bool
	noLiveReviewer bool
	planItem       string
	reasoning      map[codexReasoningKey]codexReasoningItem
	streamStarts   map[codexReasoningKey]int64
	reviewRoot     string
	reviewStarting bool
	completedTurn  string
	turnDiff       string
	predictionTurn string
	predictionText string
	cancelSample   context.CancelFunc
	readTurn       string
	readRevision   string
	totalTokens    int64
	window         *capri.ContextUsage
	compact        *codexCompaction
	goal           *codexGoalRun
	autoCompact    *protocol.Compaction
	terminals      map[string]capri.ActivityTask
	terminalLogs   map[string]*codexTerminalLog
	children       map[string]capri.ActivitySubagent
	childSpawns    map[string]string
	childStatus    map[string]codexChildFinish
	terminalWatch  codexActivityWatch
	childWatch     codexActivityWatch
}

func (connection *peer) openCodex(ctx context.Context, cwd string) error {
	method := "thread/start"
	params := object{
		"cwd": cwd,
		"config": object{
			"features.exec_permission_approvals": true,
			"features.request_permissions_tool":  true,
		},
	}
	codexThreadPolicy(params, connection.permission)
	if connection.id != "" {
		method = "thread/resume"
		params["threadId"] = connection.id
		params["excludeTurns"] = true
	}
	result, err := call(connection.client, ctx, method, params)
	if err != nil {
		var rejection *stdio.Rejection
		if method == "thread/resume" && errors.As(err, &rejection) {
			if strings.Contains(rejection.Message, "thread "+connection.id+" already has an active writer") {
				return protocol.ErrSessionInUse
			}
			if rejection.Code == -32600 && rejection.Message == "no rollout found for thread id "+connection.id {
				return fmt.Errorf("%w: %w", protocol.ErrNoRollout, err)
			}
		}
		return err
	}
	connection.id = stdio.Text(stdio.Map(result["thread"])["id"])
	connection.codex.modelProvider = stdio.Text(result["modelProvider"])
	if connection.codex.fast == nil && codexFastTier(result["serviceTier"]) {
		connection.codex.fast = new(true)
	}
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

func codexFastTier(tier any) bool {
	return tier == "priority" || tier == "fast"
}

func codexSupportsFast(model object) bool {
	for _, tier := range stdio.List(model["serviceTiers"]) {
		if codexFastTier(stdio.Map(tier)["id"]) {
			return true
		}
	}
	return slices.ContainsFunc(stdio.List(model["additionalSpeedTiers"]), codexFastTier)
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
				SupportsFast: codexSupportsFast(model),
				ModelID:      stdio.Text(model["model"]), Name: stdio.Text(model["displayName"]),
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
	fast := connection.codex.fast != nil && *connection.codex.fast
	return capri.ModelCatalog{CurrentModelID: current, AvailableModels: rows, ReasoningEffort: connection.effort, Fast: fast}, nil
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
	if fast := connection.codex.fast; fast != nil {
		params["serviceTier"] = nil
		if *fast {
			params["serviceTier"] = "priority"
		}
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
	if prompt.NativeSubmissionID != "" {
		return connection.startCodexTurn(ctx, "thread/queue/start", object{"threadId": connection.id, "queuedSubmissionId": prompt.NativeSubmissionID})
	}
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
	return connection.startCodexTurn(ctx, "turn/start", params)
}

func (connection *peer) startCodexTurn(ctx context.Context, method string, params object) error {
	result, err := call(connection.client, ctx, method, params)
	if err != nil {
		return err
	}
	turn := stdio.Text(stdio.Map(result["turn"])["id"])
	connection.mu.Lock()
	// A very short turn may have completed before this goroutine resumed.
	if turn != connection.codex.completedTurn {
		connection.turn = turn
	}
	connection.trackCodexRead(turn)
	connection.mu.Unlock()
	return nil
}

func (connection *peer) codexEvent(method string, params object, id any) bool {
	if strings.HasPrefix(method, "thread/realtime/") {
		connection.realtimeEvent(method, params)
		return true
	}
	switch method {
	case "thread/readState/changed":
		state := stdio.Map(params["readState"])
		connection.mu.Lock()
		// Receipts are broadcast even for idle threads. A manual unread
		// mark (threadStart) supersedes any automatic acknowledgement.
		connection.codex.readRevision = ""
		if connection.turn != "" && stdio.Map(state["firstUnread"])["type"] == "turn" {
			connection.codex.readRevision = stdio.Text(state["revision"])
		}
		connection.mu.Unlock()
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
			key := codexReasoningKey{stdio.Text(params["turnId"]), stdio.Text(params["itemId"])}
			connection.mu.Lock()
			connection.codex.planItem = key.item
			startMs := connection.codex.streamStarts[key]
			connection.mu.Unlock()
			connection.sink.Emit(protocol.Event{Type: protocol.Text, Text: delta, StreamStartMs: startMs})
		}
	case "item/agentMessage/delta":
		if delta := stdio.Text(params["delta"]); delta != "" {
			key := codexReasoningKey{stdio.Text(params["turnId"]), stdio.Text(params["itemId"])}
			connection.mu.Lock()
			startMs := connection.codex.streamStarts[key]
			connection.mu.Unlock()
			connection.sink.Emit(protocol.Event{Type: protocol.Text, Text: delta, StreamStartMs: startMs})
		}
	case "item/commandExecution/outputDelta":
		connection.codexTerminalDelta(stdio.Text(params["itemId"]), stdio.Text(params["delta"]))
	case "item/reasoning/summaryTextDelta":
		connection.codexReasoning(method, params)
	case "item/reasoning/textDelta":
		if delta := stdio.Text(params["delta"]); delta != "" {
			key := codexReasoningKey{stdio.Text(params["turnId"]), stdio.Text(params["itemId"])}
			connection.mu.Lock()
			startMs := connection.codex.reasoning[key].startMs
			connection.mu.Unlock()
			connection.sink.Emit(protocol.Event{Type: protocol.StreamDelta, Text: delta, StreamStartMs: startMs})
		}
	case "error":
		connection.codexReviewError(params)
	case "turn/started":
		connection.mu.Lock()
		connection.codex.turnDiff = ""
		connection.mu.Unlock()
		connection.codexReviewTurnStarted(stdio.Map(params["turn"]))
	case "turn/diff/updated":
		diff := stdio.Text(params["diff"])
		connection.mu.Lock()
		connection.codex.turnDiff = diff
		connection.mu.Unlock()
	case "turn/completed":
		connection.mu.Lock()
		connection.tools = nil
		connection.codex.reasoning = nil
		connection.codex.streamStarts = nil
		connection.mu.Unlock()
		connection.codexReviewTurnCompleted(stdio.Map(params["turn"]))
	case "item/started", "item/completed":
		item := stdio.Map(params["item"])
		if item["type"] == "reasoning" {
			connection.codexReasoning(method, params)
			return true
		}
		if item["type"] == "agentMessage" || item["type"] == "plan" {
			key := codexReasoningKey{stdio.Text(params["turnId"]), stdio.Text(item["id"])}
			var startMs int64
			connection.mu.Lock()
			if method == "item/started" {
				if connection.codex.streamStarts == nil {
					connection.codex.streamStarts = make(map[codexReasoningKey]int64)
				}
				connection.codex.streamStarts[key] = cmp.Or(number(params["startedAtMs"]), time.Now().UnixMilli())
			} else {
				startMs = connection.codex.streamStarts[key]
				delete(connection.codex.streamStarts, key)
			}
			streamed := item["type"] == "plan" && connection.codex.planItem != "" && connection.codex.planItem == item["id"]
			connection.mu.Unlock()
			if item["type"] == "plan" && method == "item/completed" {
				if text := stdio.Text(item["text"]); !streamed && text != "" {
					connection.sink.Emit(protocol.Event{Type: protocol.Text, Text: text, StreamStartMs: startMs})
				}
			}
			return true
		}
		if item["type"] == "userMessage" && method == "item/started" {
			connection.codexQueuedInput(item)
			return true
		}
		if item["type"] == "exitedReviewMode" && method == "item/completed" {
			connection.codexReviewExited(item)
			return true
		}
		if item["type"] == "contextCompaction" {
			connection.codexCompactionItem(method, stdio.Text(params["turnId"]))
			return true
		}
		connection.observeCodexItem(item, method == "item/completed")
		connection.codexTool(item, method == "item/completed", stdio.Text(params["turnId"]))
	case "item/commandExecution/requestApproval", "item/fileChange/requestApproval":
		connection.codexApproval(id, method, params)
	case "item/permissions/requestApproval":
		connection.codexPermissions(id, params)
	case "item/tool/requestUserInput":
		connection.codexQuestions(id, params)
	case "mcpServer/elicitation/request":
		connection.codexElicitation(id, params)
	case "mcpServer/oauthLogin/completed":
		connection.codexLoginCompleted(params)
	case "mcpServer/startupStatus/updated":
		connection.codexMcpStatus(params)
	case "serverRequest/resolved":
		connection.withdrawInteraction(params["requestId"])
	default:
		return false
	}
	return true
}

type codexReasoningKey struct{ turn, item string }

type codexReasoningItem struct {
	startMs  int64
	streamed bool
}

func (connection *peer) codexReasoning(method string, params object) {
	item := stdio.Map(params["item"])
	id := cmp.Or(stdio.Text(item["id"]), stdio.Text(params["itemId"]))
	key := codexReasoningKey{stdio.Text(params["turnId"]), id}
	connection.mu.Lock()
	if connection.codex.reasoning == nil {
		connection.codex.reasoning = make(map[codexReasoningKey]codexReasoningItem)
	}
	state := connection.codex.reasoning[key]
	switch method {
	case "item/started":
		state.startMs = cmp.Or(number(params["startedAtMs"]), time.Now().UnixMilli())
		connection.codex.reasoning[key] = state
	case "item/reasoning/summaryTextDelta":
		if stdio.Text(params["delta"]) != "" {
			if state.startMs == 0 {
				state.startMs = time.Now().UnixMilli()
			}
			state.streamed = true
			connection.codex.reasoning[key] = state
		}
	case "item/completed":
		delete(connection.codex.reasoning, key)
	}
	connection.mu.Unlock()

	span := protocol.ThoughtSpan{ID: id, StartMs: state.startMs}
	text := stdio.Text(params["delta"])
	if method == "item/completed" {
		endMs := number(params["completedAtMs"])
		if endMs == 0 && state.startMs > 0 {
			endMs = time.Now().UnixMilli()
		}
		span.EndMs = endMs
		// A streamed summary needs only a timing update. Some app-server
		// versions deliver the summary exclusively on completion.
		if !state.streamed {
			var summary strings.Builder
			for _, part := range stdio.List(item["summary"]) {
				summary.WriteString(stdio.Text(part))
			}
			text = summary.String()
		}
	}
	if text != "" || method == "item/completed" && state.streamed && id != "" {
		connection.sink.Emit(protocol.Event{Type: protocol.Thought, Text: text, Thought: span, StreamStartMs: state.startMs})
	}
}
