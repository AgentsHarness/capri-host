package protocol

import (
	"math"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func NewMetrics(from, to int64) Metrics {
	return Metrics{Report: capri.NewUsageReport(from, to), CostByModel: make(map[string]int64)}
}

// Add includes one measured call. Group multiple model/tool calls under one user turn.
func (m *Metrics) Add(model string, usage UsageDelta, timestamp int64, firstInTurn bool) {
	if model == "" {
		model = "unknown"
	}
	if firstInTurn {
		usage.Turns = 1
	}
	m.Report.Add(model, usage.Tokens, timestamp)
	m.Report.Sessions = 1
	m.Stats.LLMDurationMs += usage.APIDurationMs
	if usage.CostUSDTicks != nil {
		m.CostByModel[model] += *usage.CostUSDTicks
		if m.Stats.CostUSD == nil {
			m.Stats.CostUSD = new(float64)
		}
		*m.Stats.CostUSD += float64(*usage.CostUSDTicks) / 1e10
		m.Stats.CostEstimated = m.Stats.CostEstimated || usage.CostEstimated
	}
}

func (m *Metrics) SetTotals(t capri.Tokens) {
	s := &m.Stats
	s.InputTokens, s.OutputTokens, s.TotalTokens = t.InputTokens, t.OutputTokens, t.TotalTokens
	s.CachedReadTokens, s.CacheCreationTokens = t.CachedReadTokens, t.CacheCreationTokens
	s.ModelCalls = t.ModelCalls
	s.CacheHitRate = 0
	if t.InputTokens > 0 {
		s.CacheHitRate = min(1, float64(t.CachedReadTokens)/float64(t.InputTokens))
	}
}

func (m Metrics) Usage() capri.Usage {
	s := m.Stats
	u := capri.Usage{
		Tokens: capri.Tokens{InputTokens: s.InputTokens, OutputTokens: s.OutputTokens, TotalTokens: s.TotalTokens,
			CachedReadTokens: s.CachedReadTokens, CacheCreationTokens: s.CacheCreationTokens, ModelCalls: s.ModelCalls,
			Turns: s.Turns, CacheHitRate: s.CacheHitRate},
		APIDurationMs: s.LLMDurationMs, UsageIsIncomplete: m.Incomplete, CostEstimated: m.Stats.CostEstimated,
	}
	if s.CostUSD != nil {
		ticks := int64(math.Round(*s.CostUSD * 1e10))
		u.CostUSDTicks = &ticks
	}
	// A live total can lead the on-disk breakdown. Never label stale rows as
	// the breakdown of that new total.
	if m.Report != nil && m.Report.Total.TotalTokens == s.TotalTokens {
		u.ReasoningTokens = m.Report.Total.ReasoningTokens
		u.ModelUsage = make(map[string]capri.Usage, len(m.Report.ByModel))
		for model, tokens := range m.Report.ByModel {
			row := capri.Usage{Tokens: tokens, CostEstimated: m.Stats.CostEstimated}
			if ticks, ok := m.CostByModel[model]; ok {
				row.CostUSDTicks = &ticks
			}
			u.ModelUsage[model] = row
		}
	}
	return u
}
