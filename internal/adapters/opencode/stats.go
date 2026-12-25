package opencode

import (
	"context"
	"math"
	"net/url"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

var bucketLabels = map[string]string{
	"baseline":   "System",
	"files":      "Files",
	"shell":      "Shell",
	"codemode":   "Code Mode",
	"cm_catalog": "Tool Catalog",
	"skills":     "Skills",
	"reasoning":  "Reasoning",
	"chat":       "Messages",
}

func formatBucketLabel(id string) string {
	if label, ok := bucketLabels[id]; ok {
		return label
	}
	if id == "" {
		return "Other"
	}
	s := strings.ReplaceAll(id, "_", " ")
	return strings.ToUpper(s[:1]) + s[1:]
}

func (p *peer) RefreshStats(ctx context.Context, m *protocol.Metrics) error {
	var usage ocContextUsage
	if err := p.driver.getData(ctx, false, "/api/experimental/session/"+url.PathEscape(p.id)+"/context/usage", &usage); err != nil {
		return mapAPIError(err)
	}
	if usage.Window.Limit > 0 || usage.Window.Measured > 0 {
		used := usage.Window.Measured
		m.Stats.Context = &capri.ContextUsage{
			Used: &used,
			Size: usage.Window.Limit,
		}
	}
	compactions := usage.CompactionCount
	m.Compactions = &compactions
	if usage.Window.Limit > 0 && usage.Window.CompactionTrigger > 0 {
		pct := math.Round(float64(usage.Window.CompactionTrigger)*10000/float64(usage.Window.Limit)) / 100
		m.AutoCompactThresholdPercent = &pct
	}
	var cats []capri.ContextCategory
	for _, b := range usage.Buckets {
		if b.Tokens <= 0 {
			continue
		}
		cats = append(cats, capri.ContextCategory{
			Label:  formatBucketLabel(b.ID),
			Tokens: b.Tokens,
		})
	}
	if len(cats) > 0 {
		m.UsageCategories = cats
	}
	if usage.Window.Model != nil {
		if full := usage.Window.Model.fullID(); full != "" {
			m.Model = full
			m.Effort = usage.Window.Model.Variant
		}
	}
	var sess ocSessionInfo
	sessCost := float64(0)
	if err := p.driver.getData(ctx, false, "/api/session/"+url.PathEscape(p.id), &sess); err == nil {
		sessCost = sess.Cost
		p.mu.Lock()
		p.sessionCost = sess.Cost
		p.sessionTokens = sess.Tokens
		p.hasSessionUsage = sess.Cost > 0 || !sess.Tokens.zero()
		p.mu.Unlock()
	} else {
		p.mu.Lock()
		if p.hasSessionUsage {
			sessCost = p.sessionCost
		}
		p.mu.Unlock()
	}
	if len(m.MissingCost) == 0 && sessCost > 0 {
		if m.Stats.CostUSD == nil || sessCost > *m.Stats.CostUSD {
			c := sessCost
			m.Stats.CostUSD = &c
		}
	}
	return nil
}
