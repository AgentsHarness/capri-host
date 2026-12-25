package protocol

// ReplayBuilder emits normalized history rows sharing the exact JSON envelope
// and numeric types (float64 timestamps/elapsed_ms) expected by stats and the FE.
type ReplayBuilder struct {
	sessionID  string
	promptID   string
	turnStart  int64
	permission string
	rows       []map[string]any
}

func NewReplayBuilder(sessionID string) *ReplayBuilder {
	return &ReplayBuilder{sessionID: sessionID}
}

func (b *ReplayBuilder) PromptID() string          { return b.promptID }
func (b *ReplayBuilder) TurnStartMs() int64        { return b.turnStart }
func (b *ReplayBuilder) SetPrompt(id string)       { b.promptID = id }
func (b *ReplayBuilder) SetTurnStart(ms int64)     { b.turnStart = ms }
func (b *ReplayBuilder) SetPermission(perm string) { b.permission = perm }

func (b *ReplayBuilder) BeginTurn(promptID string, startMs int64) {
	b.promptID = promptID
	b.turnStart = startMs
}

func (b *ReplayBuilder) Rows() []map[string]any { return b.rows }

func (b *ReplayBuilder) Emit(stampMs int64, span ThoughtSpan, update map[string]any) map[string]any {
	meta := map[string]any{}
	if b.promptID != "" {
		meta["promptId"] = b.promptID
	}
	if stampMs > 0 {
		meta["agentTimestampMs"] = float64(stampMs)
	}
	if b.turnStart > 0 {
		meta["turnStartMs"] = float64(b.turnStart)
		meta["streamStartMs"] = float64(b.turnStart)
	}
	if update["sessionUpdate"] == "user_message_chunk" && b.permission != "" {
		meta["permission"] = b.permission
	}
	span.Attach(meta)
	row := map[string]any{
		"timestamp": float64(stampMs),
		"method":    "session/update",
		"params": map[string]any{
			"sessionId": b.sessionID,
			"update":    update,
			"_meta":     meta,
		},
	}
	b.rows = append(b.rows, row)
	return row
}

func (b *ReplayBuilder) UserText(stampMs int64, text string) map[string]any {
	return b.Emit(stampMs, ThoughtSpan{}, map[string]any{
		"sessionUpdate": "user_message_chunk",
		"content":       map[string]any{"type": "text", "text": text},
	})
}

func (b *ReplayBuilder) UserImage(stampMs int64, data, mime string) map[string]any {
	return b.Emit(stampMs, ThoughtSpan{}, map[string]any{
		"sessionUpdate": "user_message_chunk",
		"content":       map[string]any{"type": "image", "data": data, "mimeType": mime},
	})
}

func (b *ReplayBuilder) UserShell(stampMs int64, command string) map[string]any {
	return b.Emit(stampMs, ThoughtSpan{}, map[string]any{
		"sessionUpdate": "user_message_chunk",
		"content": map[string]any{
			"type":  "text",
			"text":  command,
			"_meta": map[string]any{"bash_command": command},
		},
	})
}

func (b *ReplayBuilder) UserBlock(stampMs int64, block map[string]any, interjection bool) map[string]any {
	update := map[string]any{
		"sessionUpdate": "user_message_chunk",
		"content":       block,
	}
	if interjection {
		update["_meta"] = map[string]any{"isInterjection": true}
	}
	return b.Emit(stampMs, ThoughtSpan{}, update)
}

func (b *ReplayBuilder) AssistantText(stampMs int64, text string) map[string]any {
	return b.Emit(stampMs, ThoughtSpan{}, map[string]any{
		"sessionUpdate": "agent_message_chunk",
		"content":       map[string]any{"type": "text", "text": text},
	})
}

func (b *ReplayBuilder) AssistantBlock(stampMs int64, block map[string]any) map[string]any {
	return b.Emit(stampMs, ThoughtSpan{}, map[string]any{
		"sessionUpdate": "agent_message_chunk",
		"content":       block,
	})
}

func (b *ReplayBuilder) Thought(stampMs int64, text string, span ThoughtSpan) map[string]any {
	return b.Emit(stampMs, span, map[string]any{
		"sessionUpdate": "agent_thought_chunk",
		"content":       map[string]any{"type": "text", "text": text},
	})
}

func (b *ReplayBuilder) Tool(stampMs int64, kind Kind, tool Tool) map[string]any {
	return b.Emit(stampMs, ThoughtSpan{}, tool.Update(kind))
}

func (b *ReplayBuilder) Usage(stampMs int64, modelID string, delta *UsageDelta) map[string]any {
	return b.Emit(stampMs, ThoughtSpan{}, map[string]any{
		"sessionUpdate": "usage_update",
		"modelId":       modelID,
		"usage":         delta,
	})
}

func (b *ReplayBuilder) Compaction(stampMs int64, kind Kind, reason string) map[string]any {
	update := map[string]any{
		"sessionUpdate": string(kind),
	}
	if reason != "" {
		update["reason"] = reason
	}
	return b.Emit(stampMs, ThoughtSpan{}, update)
}

func (b *ReplayBuilder) TurnCompleted(stampMs int64, stopReason string, elapsedMs int64, agentResult string) map[string]any {
	update := map[string]any{
		"sessionUpdate": "turn_completed",
		"prompt_id":     b.promptID,
		"stop_reason":   stopReason,
	}
	if elapsedMs >= 0 {
		update["elapsed_ms"] = float64(elapsedMs)
	}
	if agentResult != "" {
		update["agent_result"] = agentResult
	}
	return b.Emit(stampMs, ThoughtSpan{}, update)
}
