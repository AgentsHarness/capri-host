package pi

import (
	"context"
	"errors"
	"math"
	"strconv"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func count(v any) int64 {
	n, _ := v.(float64)
	return max(0, int64(n))
}

// Pi reports four disjoint buckets. Capri includes both cache buckets in input.
func tokens(raw object) capri.Tokens {
	read, write := count(raw["cacheRead"]), count(raw["cacheWrite"])
	input, output := count(raw["input"])+read+write, count(raw["output"])
	return capri.Tokens{InputTokens: input, OutputTokens: output, TotalTokens: input + output,
		CachedReadTokens: read, CacheCreationTokens: write, ReasoningTokens: count(raw["reasoning"])}
}

func usageOf(msg object) protocol.UsageDelta {
	raw := stdio.Map(msg["usage"])
	u := protocol.UsageDelta{Tokens: tokens(raw)}
	if msg["role"] == "assistant" {
		u.ModelCalls = 1
		u.APIDurationMs = count(msg["durationMs"])
	}
	cost := stdio.Map(raw["cost"])
	if usd, ok := cost["total"].(float64); ok && usd >= 0 {
		ticks := int64(math.Round(usd * 1e10))
		u.CostUSDTicks = &ticks
		u.CostEstimated = cost["totalFromProvider"] != true
	}
	return u
}

func messageModel(msg object) string {
	model := stdio.Text(msg["model"])
	if provider := stdio.Text(msg["provider"]); provider != "" && model != "" {
		return provider + "/" + model
	}
	return model
}

func contextTokens(msg object) *int64 {
	if msg["stopReason"] == "error" || msg["stopReason"] == "aborted" {
		return nil
	}
	raw := stdio.Map(msg["usage"])
	used := count(raw["totalTokens"])
	if n, ok := raw["totalTokens"].(float64); ok && n >= 0 {
		return &used
	}
	used = tokens(raw).TotalTokens
	if used == 0 && raw["input"] == nil && raw["output"] == nil {
		return nil
	}
	return &used
}

// RefreshStats runs on the request goroutine, never the stdio reader that
// must deliver the response. RPC totals replace, rather than add to, history.
func (connection *peer) RefreshStats(ctx context.Context, m *protocol.Metrics) error {
	raw, err := connection.Call(ctx, object{"type": "get_session_stats"})
	if err != nil {
		return err
	}
	if id := stdio.Text(raw["sessionId"]); id != "" && id != connection.nativeID {
		return errors.New("Pi 统计与当前会话不匹配")
	}
	applySessionStats(m, raw)
	return nil
}

func applySessionStats(m *protocol.Metrics, raw object) {
	v := stdio.Map(raw["tokens"])
	if v != nil && (v["input"] == nil || v["output"] == nil) {
		m.Incomplete = true
	} else if v != nil {
		t := tokens(v)
		t.ModelCalls = m.Stats.ModelCalls
		if raw["assistantMessages"] != nil {
			t.ModelCalls = count(raw["assistantMessages"])
		}
		if v["reasoning"] == nil && t.OutputTokens == m.Stats.OutputTokens {
			t.ReasoningTokens = m.Stats.ReasoningTokens
		}
		if t.InputTokens != m.Stats.InputTokens || t.OutputTokens != m.Stats.OutputTokens ||
			t.CachedReadTokens != m.Stats.CachedReadTokens || t.CacheCreationTokens != m.Stats.CacheCreationTokens || t.ModelCalls != m.Stats.ModelCalls {
			m.Stats.CostUSD = nil
			m.Stats.CostEstimated = false
		}
		m.SetTotals(t)
		if raw["userMessages"] != nil {
			m.Stats.Turns = count(raw["userMessages"])
		}
		if raw["toolCalls"] != nil {
			m.Stats.Steps = count(raw["toolCalls"])
		}
		if raw["totalMessages"] != nil {
			messages := count(raw["totalMessages"])
			m.Messages = &messages
		}
	}
	if cost, ok := raw["cost"].(float64); ok && cost >= 0 {
		if m.Stats.CostUSD == nil {
			m.Stats.CostEstimated = true
		}
		m.Stats.CostUSD = &cost
	}
	if c := stdio.Map(raw["contextUsage"]); c != nil {
		window := &capri.ContextUsage{Size: count(c["contextWindow"])}
		if n, ok := c["tokens"].(float64); ok && n >= 0 {
			used := int64(n)
			window.Used = &used
		}
		m.Stats.Context = window
	}
}

// Only the active branch determines model/context. Pi bills every entry,
// including compacted messages, other branches and tool-reported usage.
type branchState struct {
	model, effort, api string
	used               *int64
	compactions        int64
	turn               string
}

func (driver Driver) Statistics(ctx context.Context, record protocol.HistorySource, from, to int64) (protocol.Metrics, error) {
	m := protocol.NewMetrics(from, to)
	states := make(map[string]branchState)
	counted := make(map[string]bool)
	var leaf branchState
	var messages, timedOutput int64
	err := readNative(ctx, record, func(entry object, _ bool) {
		id := stdio.Text(entry["id"])
		if _, seen := states[id]; id != "" && seen {
			return
		}
		leaf = states[stdio.Text(entry["parentId"])]
		msg := stdio.Map(entry["message"])
		var bill object
		switch entry["type"] {
		case "model_change":
			leaf.model = modelID(object{"provider": entry["provider"], "id": entry["modelId"]})
			leaf.api = ""
			leaf.used = nil
		case "thinking_level_change":
			leaf.effort = stdio.Text(entry["thinkingLevel"])
		case "compaction":
			leaf.compactions++
			leaf.used = nil
			bill = entry
		case "branch_summary", "usage":
			bill = entry
		case "message":
			messages++
			switch msg["role"] {
			case "user":
				m.Stats.Turns++
				leaf.turn = id
				if id == "" {
					leaf.turn = strconv.FormatInt(messages, 10)
				}
			case "assistant":
				bill = msg
				if model := messageModel(msg); model != "" {
					leaf.model = model
				}
				if level := stdio.Text(msg["thinkingLevel"]); level != "" {
					leaf.effort = level
				}
				leaf.api = stdio.Text(msg["api"])
				if used := contextTokens(msg); used != nil {
					leaf.used = used
				}
				for _, part := range stdio.List(msg["content"]) {
					if stdio.Map(part)["type"] == "toolCall" {
						m.Stats.Steps++
					}
				}
			case "toolResult":
				bill = msg
				m.Stats.ToolDurationMs += count(msg["durationMs"])
			}
		}
		states[id] = leaf
		if stdio.Map(bill["usage"]) == nil {
			if bill["role"] == "assistant" {
				m.Incomplete = true
			}
			return
		}
		stamp, err := time.Parse(time.RFC3339Nano, stdio.Text(entry["timestamp"]))
		sec := count(msg["timestamp"]) / 1000
		if err == nil {
			sec = stamp.Unix()
		}
		if sec < m.Report.From || sec > m.Report.To {
			return
		}
		u := usageOf(bill)
		if u.APIDurationMs > 0 {
			timedOutput += u.OutputTokens
		}
		m.Add(messageModel(bill), u, sec, leaf.turn != "" && !counted[leaf.turn])
		counted[leaf.turn] = true
	})
	if err != nil {
		return protocol.Metrics{}, err
	}
	m.SetTotals(m.Report.Total)
	if m.Stats.LLMDurationMs > 0 {
		m.Stats.TokensPerSec = float64(timedOutput) * 1000 / float64(m.Stats.LLMDurationMs)
	}
	m.Model, m.Effort, m.API = leaf.model, leaf.effort, leaf.api
	m.Messages, m.Compactions = &messages, &leaf.compactions
	m.Stats.Context = &capri.ContextUsage{Used: leaf.used}
	return m, nil
}
