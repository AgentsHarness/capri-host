package rpc

import (
	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type codexTokens struct {
	Input     int64 `json:"input_tokens"`
	Cached    int64 `json:"cached_input_tokens"`
	Created   int64 `json:"cache_write_input_tokens"`
	Output    int64 `json:"output_tokens"`
	Reasoning int64 `json:"reasoning_output_tokens"`
	Total     int64 `json:"total_tokens"`
}

func (usage codexTokens) delta() (protocol.UsageDelta, bool) {
	if usage.Total <= 0 || usage.Input < 0 || usage.Output < 0 || usage.Input+usage.Output != usage.Total ||
		usage.Cached < 0 || usage.Created < 0 || usage.Cached > usage.Input-usage.Created ||
		usage.Reasoning < 0 || usage.Reasoning > usage.Output {
		return protocol.UsageDelta{}, false
	}
	return protocol.UsageDelta{Tokens: capri.Tokens{
		InputTokens: usage.Input, OutputTokens: usage.Output, TotalTokens: usage.Total, ModelCalls: 1,
		CachedReadTokens: usage.Cached, CacheCreationTokens: usage.Created, ReasoningTokens: usage.Reasoning,
	}}, true
}

func (connection *peer) codexUsage(params object) {
	var snapshot struct {
		Last struct {
			TotalTokens           *int64
			InputTokens           int64
			OutputTokens          int64
			CachedInputTokens     int64
			CacheWriteInputTokens int64
			ReasoningOutputTokens int64
		}
		Total              struct{ TotalTokens int64 }
		ModelContextWindow int64
	}
	if decodeResult(stdio.Map(params["tokenUsage"]), &snapshot) != nil {
		return
	}
	last := snapshot.Last
	if last.TotalTokens == nil || *last.TotalTokens < 0 {
		return
	}
	window := &capri.ContextUsage{Used: last.TotalTokens, Size: max(0, snapshot.ModelContextWindow)}
	event := protocol.Event{Type: protocol.Usage, Context: window}
	turn := stdio.Text(params["turnId"])
	connection.mu.Lock()
	state := &connection.codex
	if turn != "" && connection.turn != "" && turn != connection.turn {
		connection.mu.Unlock()
		return
	}
	// Resume replays the latest totals. Compaction also repeats the prior
	// reading, then changes last.totalTokens to a window estimate without a
	// new charge. Only an advance in the thread total identifies a model call.
	advanced := snapshot.Total.TotalTokens > state.totalTokens
	state.totalTokens = max(state.totalTokens, snapshot.Total.TotalTokens)
	state.window = window
	if advanced {
		usage := codexTokens{
			Total: *last.TotalTokens, Input: last.InputTokens, Output: last.OutputTokens,
			Cached: last.CachedInputTokens, Created: last.CacheWriteInputTokens, Reasoning: last.ReasoningOutputTokens,
		}
		if delta, ok := usage.delta(); ok {
			event.Usage = &delta
		}
	}
	if job := state.compact; job != nil {
		if turn == job.turn && job.turn != "" {
			job.window = window
			if event.Usage != nil {
				job.usage = event.Usage
			}
		}
		connection.mu.Unlock()
		return
	}
	// A resume snapshot can arrive after turn/start was sent but before
	// turn/started. Never attribute it to that new prompt.
	if turn != "" && connection.turn == "" {
		connection.mu.Unlock()
		return
	}
	connection.mu.Unlock()
	connection.sink.Emit(event)
}
