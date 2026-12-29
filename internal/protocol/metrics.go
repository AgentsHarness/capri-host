package protocol

import (
	"math"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func NewMetrics(from, to int64) Metrics {
	return Metrics{
		Report:           capri.NewUsageReport(from, to),
		CostByModel:      make(map[string]int64),
		EstimatedByModel: make(map[string]bool),
		MissingCost:      make(map[string]bool),
	}
}

// Add includes one measured call. Group multiple model/tool calls under one user turn.
func (m *Metrics) Add(model string, usage UsageDelta, timestamp int64, firstInTurn bool) {
	if model == "" {
		model = "unknown"
	}
	usage.Turns = 0
	if firstInTurn {
		usage.Turns = 1
	}
	m.Report.Add(model, usage.Tokens, timestamp)
	m.Report.Sessions = 1
	m.Stats.LLMDurationMs += usage.APIDurationMs
	if usage.CostUSDTicks == nil {
		m.MissingCost[model] = true
		m.Stats.CostUSD = nil
		m.Stats.CostEstimated = false
		return
	}
	m.EstimatedByModel[model] = m.EstimatedByModel[model] || usage.CostEstimated
	m.CostByModel[model] += *usage.CostUSDTicks
	if len(m.MissingCost) == 0 {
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
	s.ReasoningTokens = t.ReasoningTokens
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
			ReasoningTokens: s.ReasoningTokens, Turns: s.Turns, CacheHitRate: s.CacheHitRate},
		APIDurationMs:     s.LLMDurationMs,
		UsageIsIncomplete: m.Incomplete || s.UsageIsIncomplete,
		ReasoningOmitted:  m.ReasoningOmitted,
		CostIsPartial:     s.CostUSD == nil && len(m.MissingCost) > 0 && len(m.CostByModel) > 0,
		CostEstimated:     s.CostEstimated,
	}
	if s.CostUSD != nil {
		ticks := int64(math.Round(*s.CostUSD * 1e10))
		u.CostUSDTicks = &ticks
	}
	// A live total can lead the on-disk breakdown. Never label stale rows as
	// the breakdown of that new total.
	if m.Report != nil {
		total := m.Report.Total
		total.Turns = s.Turns
		if total != u.Tokens {
			return u
		}
		u.ModelUsage = make(map[string]capri.Usage, len(m.Report.ByModel))
		for model, tokens := range m.Report.ByModel {
			row := capri.Usage{Tokens: tokens, CostEstimated: m.EstimatedByModel[model]}
			if ticks, ok := m.CostByModel[model]; ok && !m.MissingCost[model] {
				row.CostUSDTicks = &ticks
			}
			u.ModelUsage[model] = row
		}
	}
	return u
}
