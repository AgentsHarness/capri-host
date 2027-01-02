package rpc

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Only a rejection for this conversation can establish that another writer
// owns it. A busy turn or a transport failure says nothing about ownership.
func (connection *peer) acpSessionError(err error) error {
	var rejection *stdio.Rejection
	if connection.id != "" && errors.As(err, &rejection) {
		switch connection.driver.Kind {
		case "dsh":
			if rejection.Message == "session "+strconv.Quote(connection.id)+" is already owned by an active write handle" {
				return protocol.ErrSessionInUse
			}
		case "agy":
			if rejection.Message == "conversation "+connection.id+": leased by another host" ||
				rejection.Message == "conversation lease lost to another host" {
				return protocol.ErrSessionInUse
			}
		}
	}
	if connection.driver.Kind == "agy" {
		return agyError(err)
	}
	return err
}

func (connection *peer) openACP(ctx context.Context, record protocol.OpenOptions) error {
	agentPreset := record.AgentPreset
	params := object{"cwd": record.Cwd, "mcpServers": []any{}}
	if connection.driver.Kind == "agy" && len(record.AdditionalDirectories) > 0 {
		if stdio.Map(connection.driver.sessionCaps["additionalDirectories"]) == nil {
			return protocol.ErrUnsupported
		}
		params["additionalDirectories"] = record.AdditionalDirectories
	}
	method := "session/new"
	if connection.id != "" {
		method = "session/resume"
		params["sessionId"] = connection.id
	} else if agentPreset != "" {
		params["_meta"] = object{"agentPreset": agentPreset}
	}
	result, err := call(connection.client, ctx, method, params)
	if err != nil {
		return connection.acpSessionError(err)
	}
	if returned := stdio.Text(result["sessionId"]); method == "session/resume" && returned != "" && returned != connection.id {
		return protocol.ErrConflict
	}
	if method == "session/new" {
		connection.id = stdio.Text(result["sessionId"])
		if agentPreset != "" && stdio.Map(result["_meta"])["agentPreset"] != agentPreset {
			if connection.id != "" {
				_, _ = call(connection.client, ctx, "session/close", object{"sessionId": connection.id})
			}
			return errors.New("DSH 未确认所选对话模式")
		}
	}
	if returnedPreset := stdio.Text(stdio.Map(result["_meta"])["agentPreset"]); returnedPreset != "" {
		connection.mu.Lock()
		connection.agentPreset = returnedPreset
		connection.mu.Unlock()
	}
	connection.setOptions(result)
	if method == "session/new" && connection.driver.Kind == "dsh" && (record.Permission != "" || record.Plan != nil) {
		state, err := connection.Modes(ctx, capri.ModePatch{Permission: record.Permission, Plan: record.Plan})
		if err == nil && (record.Permission != "" && state.Permission != record.Permission ||
			record.Plan != nil && (state.Plan == nil || *state.Plan != *record.Plan)) {
			err = protocol.ErrConflict
		}
		if err != nil {
			if connection.id != "" {
				_, _ = call(connection.client, ctx, "session/close", object{"sessionId": connection.id})
			}
			return err
		}
	}
	return nil
}

func (connection *peer) setOptions(result object) {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	if connection.driver != nil && connection.driver.Kind == "agy" {
		if parsed := parseAGYACPModels(result["models"]); len(parsed) > 0 {
			connection.agyEfforts = parsed
		}
	}
	options, ok := result["configOptions"].([]any)
	if !ok {
		return
	}
	connection.options = options
	connection.model = stdio.Text(acpConfig(options, "model")["currentValue"])
	connection.effort, _ = dshEfforts(options)
	if connection.driver != nil && connection.driver.Kind == "agy" && connection.permission != agyFullAccessMode {
		if native := stdio.Text(acpConfig(options, "mode")["currentValue"]); native != "" {
			connection.permission = native
		}
	}
}

func acpConfig(options []any, id string) object {
	for _, raw := range options {
		entry := stdio.Map(raw)
		if entry["id"] == id {
			return entry
		}
	}
	return nil
}

type groupedOption struct {
	option object
	group  string
}

// ACP select options may be grouped by provider. The value itself is
// opaque (DSH currently encodes a JSON tuple), including any whitespace.
func selectOptions(entry object) []object {
	grouped := selectOptionsWithGroup(entry, "")
	out := make([]object, 0, len(grouped))
	for _, item := range grouped {
		out = append(out, item.option)
	}
	return out
}

func selectOptionsWithGroup(entry object, group string) []groupedOption {
	var out []groupedOption
	for _, v := range stdio.List(entry["options"]) {
		option := stdio.Map(v)
		if option["options"] != nil {
			nextGroup := cmp.Or(stdio.Text(option["name"]), stdio.Text(option["group"]), group)
			out = append(out, selectOptionsWithGroup(option, nextGroup)...)
		} else if _, ok := option["value"].(string); ok {
			out = append(out, groupedOption{option: option, group: group})
		}
	}
	return out
}

func parseDSHModelTuple(id string) (provider, model string, ok bool) {
	var tuple []string
	if len(id) < 2 || id[0] != '[' || json.Unmarshal([]byte(id), &tuple) != nil || len(tuple) != 2 {
		return "", "", false
	}
	if tuple[0] == "" && tuple[1] == "" {
		return "", "", false
	}
	return tuple[0], tuple[1], true
}

func dshProviderDisplayName(label, provider string) string {
	trimmed := strings.TrimSpace(label)
	switch strings.ToLower(cmp.Or(trimmed, provider)) {
	case "deepseek-official":
		return "DeepSeek API"
	case "deepseek-account":
		return "DeepSeek Account"
	}
	return cmp.Or(trimmed, provider)
}

// DSH encodes opaque model IDs as JSON tuples `["provider","model"]`. When two
// providers advertise the same model display name (e.g. DeepSeek API and
// DeepSeek Account both listing "DeepSeek-V4-Pro"), disambiguate with the
// human-readable provider label so the UI never falls back to the raw JSON array.
func disambiguateDSHModels(rows []capri.CatalogModel, groups []string) {
	for i := range rows {
		trimmed := strings.TrimSpace(rows[i].Name)
		if trimmed == "" {
			if provider, model, ok := parseDSHModelTuple(rows[i].ModelID); ok {
				rows[i].Name = cmp.Or(model, provider)
			}
		} else if provider, model, ok := parseDSHModelTuple(trimmed); ok {
			rows[i].Name = cmp.Or(model, provider)
		} else {
			rows[i].Name = trimmed
		}
	}
	counts := make(map[string]int, len(rows))
	for _, row := range rows {
		if key := strings.ToLower(strings.TrimSpace(row.Name)); key != "" {
			counts[key]++
		}
	}
	for i := range rows {
		key := strings.ToLower(strings.TrimSpace(rows[i].Name))
		if counts[key] <= 1 {
			continue
		}
		var groupLabel string
		if i < len(groups) {
			groupLabel = groups[i]
		}
		provider, _, _ := parseDSHModelTuple(rows[i].ModelID)
		if providerLabel := dshProviderDisplayName(groupLabel, provider); providerLabel != "" {
			rows[i].Name = rows[i].Name + " · " + providerLabel
		}
	}
	clear(counts)
	for _, row := range rows {
		if key := strings.ToLower(strings.TrimSpace(row.Name)); key != "" {
			counts[key]++
		}
	}
	for i := range rows {
		key := strings.ToLower(strings.TrimSpace(rows[i].Name))
		if counts[key] <= 1 {
			continue
		}
		if provider, model, ok := parseDSHModelTuple(rows[i].ModelID); ok {
			suffix := cmp.Or(model, provider)
			if suffix != "" {
				rows[i].Name = rows[i].Name + " · " + suffix
			}
		}
	}
}

func (connection *peer) acpModels() capri.ModelCatalog {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	rows := []capri.CatalogModel{}
	groups := []string{}
	for _, item := range selectOptionsWithGroup(acpConfig(connection.options, "model"), "") {
		option := item.option
		model := stdio.Text(option["value"])
		if model == "" {
			continue
		}
		row := capri.CatalogModel{
			ModelID: model, Name: stdio.Text(option["name"]),
			Description: stdio.Text(option["description"]), SupportsImages: new(connection.driver != nil && connection.driver.Kind == "agy" && connection.images),
		}
		if row.ModelID == connection.model {
			readDSHEfforts(&row, connection.options)
		} else if connection.driver != nil && connection.driver.Kind == "agy" {
			applyAGYEfforts(&row, connection.agyEfforts)
		}
		rows = append(rows, row)
		groups = append(groups, item.group)
	}
	if connection.driver == nil || connection.driver.Kind == "dsh" {
		disambiguateDSHModels(rows, groups)
	}
	return capri.ModelCatalog{SupportsImages: new(connection.images), AvailableModels: rows, CurrentModelID: connection.model, ReasoningEffort: connection.effort}
}

// The ACP reader also calls acpModels while dispatching notifications.
// Keep the additional request on the caller side of that reader.
func (connection *peer) currentDSHModels(ctx context.Context) (capri.ModelCatalog, error) {
	catalog := connection.acpModels()
	for i := range catalog.AvailableModels {
		row := &catalog.AvailableModels[i]
		if row.ModelID == catalog.CurrentModelID {
			return catalog, connection.describeDSHModel(ctx, row)
		}
	}
	catalog.SupportsImages = new(false)
	return catalog, nil
}

func (connection *peer) describeDSHModel(ctx context.Context, row *capri.CatalogModel) error {
	// Unknown routes can still be selected or replaced. Don't admit images
	// without an exact capability in addition to the ACP handshake.
	result, err := call(connection.client, ctx, "_capri/modelInfo", object{"sessionId": connection.id})
	if err != nil {
		var rejected *stdio.Rejection
		if errors.As(err, &rejected) {
			return nil
		}
		return err
	}
	var info struct {
		SessionID      string
		ModelID        string
		SupportsImages bool
		ContextWindow  int64
	}
	if decodeResult(result, &info) != nil || info.SessionID != connection.id || info.ModelID != row.ModelID || info.ContextWindow < 0 {
		return protocol.ErrConflict
	}
	row.SupportsImages = new(connection.images && info.SupportsImages)
	row.ContextWindow = info.ContextWindow
	return nil
}

type dshEffort struct {
	native string
	capri.EffortOption
}

// ACP advertises an explicit empty string for Provider default. The public
// protocol reserves empty for an omitted choice. Allocate a distinct value
// only within this model's selector, retaining the native value for writes.
func dshEfforts(options []any) (string, []dshEffort) {
	entry := acpConfig(options, "reasoning_effort")
	if entry == nil {
		entry = acpConfig(options, "thought_level")
	}
	current, hasCurrent := entry["currentValue"].(string)
	var levels []dshEffort
	seen := make(map[string]bool)
	provider := -1
	for _, option := range selectOptions(entry) {
		value := stdio.Text(option["value"])
		if seen[value] {
			continue
		}
		seen[value] = true
		if value == "" {
			provider = len(levels)
		}
		levels = append(levels, dshEffort{
			native:       value,
			EffortOption: capri.EffortOption{Value: value, Label: stdio.Text(option["name"])},
		})
	}
	if provider < 0 {
		return current, levels
	}
	alias := "default"
	if seen[alias] {
		alias = "provider-default"
		for n := 2; seen[alias]; n++ {
			alias = "provider-default-" + strconv.Itoa(n)
		}
	}
	levels[provider].Value = alias
	levels[provider].Default = true
	if hasCurrent && current == "" {
		current = alias
	}
	return current, levels
}

// ACP's reasoning selector describes only the model active in this response.
func readDSHEfforts(row *capri.CatalogModel, options []any) {
	_, levels := dshEfforts(options)
	for _, level := range levels {
		row.ReasoningEfforts = append(row.ReasoningEfforts, level.Value)
		row.EffortOptions = append(row.EffortOptions, level.EffortOption)
		if level.Default {
			row.DefaultEffort = level.Value
		}
	}
	row.SupportsReasoning = new(len(levels) > 0)
}

func (connection *peer) dshEffortValue(model, effort string) (string, error) {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	if connection.model == "" || connection.model != model {
		return "", protocol.ErrConflict
	}
	_, levels := dshEfforts(connection.options)
	for _, level := range levels {
		if level.Value == effort {
			return level.native, nil
		}
	}
	return "", protocol.ErrInvalid
}

func (connection *peer) setACPOption(ctx context.Context, id, value string) error {
	result, err := call(connection.client, ctx, "session/set_config_option", object{"sessionId": connection.id, "configId": id, "value": value})
	if err != nil {
		if connection.driver != nil && connection.driver.Kind == "agy" {
			return agyError(err)
		}
		return err
	}
	connection.setOptions(result)
	return nil
}

func (connection *peer) setACPModel(ctx context.Context, model, effort string) error {
	connection.mu.Lock()
	current := connection.model
	connection.mu.Unlock()
	if model == "" {
		model = current
	} else if model != current || effort == "" {
		if err := connection.setACPOption(ctx, "model", model); err != nil {
			return err
		}
	}
	if effort == "" {
		return nil
	}
	// Switching the model replaces the selector. Resolve against the reply,
	// never against the previous model or a cached preview.
	value, err := connection.dshEffortValue(model, effort)
	if err != nil {
		return err
	}
	if connection.driver.Kind == "agy" {
		return connection.setACPOption(ctx, "thought_level", value)
	}
	return connection.setACPOption(ctx, "reasoning_effort", value)
}

func (connection *peer) startACP(ctx context.Context, prompt protocol.Prompt) error {
	for _, block := range prompt.Blocks {
		if block["type"] == "image" && !connection.images {
			return errors.New("Agent 未声明图片输入能力")
		}
	}
	return connection.beginACP(ctx, prompt.ID, "session/prompt", object{"prompt": prompt.Blocks})
}

type dshTurnBudget struct {
	agySteers   chan agySteer
	agyUsage    capri.Tokens
	agyThoughts agyThoughtStream
	done        <-chan struct{}
	cancel      context.CancelCauseFunc
	timer       *time.Timer
	started     time.Time
	remaining   time.Duration
	dialogs     map[string]bool
	waiting     int
}

func newDSHTurnBudget() (context.Context, *dshTurnBudget) {
	ctx, cancel := context.WithCancelCause(context.Background())
	budget := &dshTurnBudget{cancel: cancel, started: time.Now(), remaining: 2 * time.Hour, dialogs: make(map[string]bool)}
	budget.timer = time.AfterFunc(budget.remaining, func() { cancel(context.DeadlineExceeded) })
	return ctx, budget
}

func (budget *dshTurnBudget) pause(id string) {
	if _, seen := budget.dialogs[id]; seen {
		return
	}
	if budget.waiting == 0 {
		if !budget.timer.Stop() {
			return
		}
		budget.remaining -= time.Since(budget.started)
	}
	budget.dialogs[id] = true
	budget.waiting++
}

func (budget *dshTurnBudget) resume(id string) {
	if !budget.dialogs[id] {
		return
	}
	budget.dialogs[id] = false
	budget.waiting--
	if budget.waiting == 0 {
		budget.started = time.Now()
		budget.timer.Reset(budget.remaining)
	}
}

func (connection *peer) endDSHBudget(budget *dshTurnBudget) {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	budget.timer.Stop()
	budget.cancel(nil)
	if connection.dshBudget == budget {
		connection.dshBudget = nil
		connection.tools = nil
	}
}

func (connection *peer) beginACP(ctx context.Context, turn, method string, params object) error {
	// ACP replies only at turn end. Write first so an immediate cancel
	// cannot overtake the prompt, then wait independently of Start's context.
	params["sessionId"] = connection.id
	connection.mu.Lock()
	if connection.dshBudget != nil {
		connection.mu.Unlock()
		return protocol.ErrBusy
	}
	turnCtx, budget := newDSHTurnBudget()
	if connection.driver.Kind == "agy" {
		budget.agySteers = make(chan agySteer)
		budget.agyThoughts = agyThoughtStream{turn: turn, since: budget.started.UnixMilli()}
		budget.done = turnCtx.Done()
	}
	connection.dshBudget = budget
	connection.mu.Unlock()
	wait, err := connection.client.BeginCall(ctx, object{"jsonrpc": "2.0", "method": method, "params": params})
	if err != nil {
		connection.endDSHBudget(budget)
		if connection.driver.Kind == "agy" {
			return agyError(err)
		}
		return err
	}
	go func() {
		var result object
		var err error
		if budget.agySteers != nil {
			result, err = connection.waitAGYTurn(turnCtx, budget.agySteers, wait)
		} else {
			result, err = wait(turnCtx)
		}
		if errors.Is(err, context.Canceled) {
			err = context.Cause(turnCtx)
		}
		connection.endDSHBudget(budget)
		if budget.agySteers != nil {
			budget.agyThoughts.finish(connection)
		}
		event := protocol.Event{Type: protocol.Done}
		if err != nil {
			event = protocol.FailedTurn(turn, connection.acpSessionError(err))
		} else if result["stopReason"] == "cancelled" {
			event.Type = protocol.Cancelled
		}
		event.TurnID = turn
		connection.sink.Emit(event)
	}()
	return nil
}

func (connection *peer) acpEvent(method string, params object, id any) bool {
	if connection.driver.Kind == "agy" {
		switch method {
		case "elicitation/create":
			if id == nil || (params["mode"] != nil && params["mode"] != "form") {
				return false
			}
			connection.closeAGYThought(number(stdio.Map(params["_meta"])["agentTimestampMs"]))
			card := fields(params, "message", "requestedSchema")
			card["mode"], card["serverName"] = "form", "Antigravity CLI"
			connection.askElicitation(id, card)
			return true
		case "session/update", "session/request_permission":
		default:
			return false
		}
	}
	if strings.HasPrefix(method, "_capri/activity/") {
		connection.harnessActivity(method, params)
		return true
	}
	switch method {
	case "_capri/delivery":
		connection.dshDelivery(params)
	case "_capri/deliveryEnd":
		if id := stdio.Text(params["id"]); id != "" {
			event := protocol.Event{Type: protocol.Done, TurnID: id}
			if message := stdio.Text(params["error"]); message != "" {
				event.Type, event.Text = protocol.Failed, message
			} else if params["cancelled"] == true {
				event.Type = protocol.Cancelled
			}
			connection.sink.Emit(event)
		}
	case "_capri/questions", "_capri/questions/cancelled":
		connection.harnessQuestions(id, params)
	case "_capri/steered":
		connection.harnessSteered(params)
	case "_capri/usage":
		connection.harnessUsage(params)
	case "_capri/streamDelta":
		if text := stdio.Text(params["text"]); text != "" {
			connection.sink.Emit(protocol.Event{
				Type:          protocol.StreamDelta,
				Text:          text,
				StreamStartMs: number(params["streamStartMs"]),
				TimestampMs:   number(params["time"]),
			})
		}
	case "session/update":
		update := stdio.Map(params["update"])
		meta := stdio.Map(params["_meta"])
		stamp := number(meta["agentTimestampMs"])
		switch update["sessionUpdate"] {
		case "usage_update":
			used, hasUsed := update["used"].(float64)
			size, _ := update["size"].(float64)
			if hasUsed && used >= 0 {
				n := int64(used)
				window := &capri.ContextUsage{Used: &n, Size: int64(size)}
				event := protocol.Event{Type: protocol.Usage, Context: window}
				if connection.driver.Kind == "agy" {
					connection.mu.Lock()
					if job := connection.agyCompact; job != nil {
						if window.Size > 0 {
							job.size = window.Size
						}
						addUsageDelta(&job.usage, job.budget.agyUsageDelta(update))
						connection.mu.Unlock()
						return true
					}
					connection.agyContext = window
					event.Usage = connection.dshBudget.agyUsageDelta(update)
					connection.mu.Unlock()
					if event.Usage != nil {
						connection.closeAGYThought(stamp)
					}
				}
				connection.sink.Emit(event)
			}
		case "agent_message_chunk", "agent_thought_chunk":
			event := protocol.Event{
				Type:          protocol.Text,
				Text:          stdio.Text(stdio.Map(update["content"])["text"]),
				StreamStartMs: number(meta["streamStartMs"]),
				TimestampMs:   stamp,
			}
			if update["sessionUpdate"] == "agent_thought_chunk" {
				event.Type = protocol.Thought
				if span := stdio.Map(params["capriThought"]); span != nil {
					event.Thought = dshSpan(stdio.Text(update["messageId"]), int(number(span["index"])), number(span["startMs"]), number(span["endMs"]))
				}
			}
			if connection.driver.Kind == "agy" && event.Text != "" {
				connection.agyChunk(&event)
			}
			connection.sink.Emit(event)
		case "tool_call", "tool_call_update":
			if connection.driver.Kind == "agy" && update["sessionUpdate"] == "tool_call" {
				connection.closeAGYThought(stamp)
			}
			connection.acpTool(update)
			if connection.agyWake != nil {
				switch update["name"] {
				case "run_command", "invoke_subagent", "send_message":
					select {
					case connection.agyWake <- struct{}{}:
					default:
					}
				}
			}
		case "config_option_update":
			connection.setOptions(update)
			data := connection.acpModels()
			connection.sink.Emit(protocol.Event{Type: protocol.Model, Model: data.CurrentModelID, Effort: &data.ReasoningEffort})
		}
	case "session/request_permission":
		if connection.driver.Kind == "agy" {
			connection.closeAGYThought(number(stdio.Map(params["_meta"])["agentTimestampMs"]))
		}
		call := stdio.Map(params["toolCall"])
		title, record := connection.approval(stdio.Text(call["toolCallId"]))
		if title == "" {
			title = stdio.Text(call["title"])
		}
		if title == "" {
			title = "Agent 请求执行工具"
		}
		req := protocol.Interaction{Kind: protocol.Permission, Title: title}
		denials := make(map[string]bool)
		var allowOnce, allowAlways string
		for _, raw := range stdio.List(params["options"]) {
			item := stdio.Map(raw)
			option := protocol.Option{ID: stdio.Text(item["optionId"]), Label: stdio.Text(item["name"])}
			switch item["kind"] {
			case "allow_once":
				option.Label = "仅允许本次"
				if allowOnce == "" && option.ID != "" {
					allowOnce = option.ID
				}
			case "allow_always":
				if allowAlways == "" && option.ID != "" {
					allowAlways = option.ID
				}
			case "reject_once":
				option.Label = "拒绝"
			}
			denials[option.ID] = item["kind"] == "reject_once" || item["kind"] == "reject_always"
			req.Options = append(req.Options, option)
		}
		if autoAllow := cmp.Or(allowOnce, allowAlways); connection.agyAutoApprove() && autoAllow != "" {
			record(false, false)
			_ = connection.reply(id, object{"outcome": object{"outcome": "selected", "optionId": autoAllow}})
			return true
		}
		connection.ask(id, req, func(answer protocol.Answer) error {
			outcome := object{"outcome": "cancelled"}
			if !answer.Cancelled && answer.OptionID != "" {
				outcome = object{"outcome": "selected", "optionId": answer.OptionID}
			}
			record(denials[answer.OptionID], answer.Cancelled)
			return connection.reply(id, object{"outcome": outcome})
		})
	default:
		return false
	}
	return true
}
