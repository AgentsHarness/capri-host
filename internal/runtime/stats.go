package runtime

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// The cached value is immutable. Live RPC replaces fields on a copy, without
// holding the event lock or launching an idle agent just to read history.
type metricsCache struct {
	path     string
	size     int64
	modified time.Time
	revision string
	metrics  protocol.Metrics
}

func (current *session) storedMetrics(ctx context.Context, record Record, driver protocol.NativeStats, from, to int64) (protocol.Metrics, error) {
	if record.NativeReplay && driver == nil {
		return current.historyMetrics(ctx, from, to)
	}
	native := driver != nil
	path := record.File
	if current.nativeHistory != nil && path == "" {
		return protocol.NewMetrics(from, to), nil
	}
	if current.nativeHistory == nil && (!native || path == "") {
		path = filepath.Join(current.manager.dir, record.ID+".jsonl")
		native = false
	}
	info, err := os.Stat(path)
	if record.NativeReplay && errors.Is(err, os.ErrNotExist) {
		// A new session has no transcript yet. Older CLI versions may only
		// provide turns and tools through ACP replay.
		m, err := current.historyMetrics(ctx, from, to)
		m.Incomplete = m.Incomplete || record.Persisted && m.Stats.Turns > 0
		return m, err
	}
	if errors.Is(err, os.ErrNotExist) && native && current.nativeHistory == nil {
		path, native = filepath.Join(current.manager.dir, record.ID+".jsonl"), false
		info, err = os.Stat(path)
	}
	if errors.Is(err, os.ErrNotExist) && (current.nativeHistory == nil || !record.Persisted) {
		return protocol.NewMetrics(from, to), nil
	}
	if err != nil {
		return protocol.Metrics{}, err
	}
	size := info.Size()
	var revision string
	if source, ok := driver.(protocol.StatsRevisioner); native && ok {
		revision = source.StatsRevision()
	}
	if cached := current.cached; from == 0 && to == 0 && cached != nil && cached.path == path && cached.size == size && cached.modified.Equal(info.ModTime()) && cached.revision == revision {
		return cached.metrics, nil
	}
	var m protocol.Metrics
	if native {
		m, err = driver.Statistics(ctx, record.source(size), from, to)
	} else {
		m, err = current.historyMetrics(ctx, from, to)
	}
	if err == nil && from == 0 && to == 0 {
		current.cached = &metricsCache{path, size, info.ModTime(), revision, m}
	}
	return m, err
}

type toolInterval struct{ start, end int64 }

// A turn can run several tools concurrently. Subtract the union of their
// intervals once, even when the archive lists them in completion order.
func nonToolDuration(start, end int64, tools []toolInterval) int64 {
	if start <= 0 || end <= start {
		return 0
	}
	slices.SortFunc(tools, func(a, b toolInterval) int { return cmp.Compare(a.start, b.start) })
	remaining := end - start
	for _, tool := range tools {
		remaining -= max(0, min(end, tool.end)-max(start, tool.start))
		start = max(start, tool.end)
	}
	return remaining
}

func asInt64(v any) int64 {
	switch n := v.(type) {
	case float64:
		return int64(n)
	case int64:
		return n
	case int:
		return int64(n)
	case json.Number:
		i, _ := n.Int64()
		return i
	default:
		return 0
	}
}

// Basic counts and timings work for every adapter. A usage_update may
// additionally contain a normalized per-call usage, independent of context.
func (current *session) historyMetrics(ctx context.Context, from, to int64) (protocol.Metrics, error) {
	m := protocol.NewMetrics(from, to)
	rows, err := current.history(ctx)
	if err != nil {
		return m, err
	}
	starts := make(map[string]int64)
	var tools []toolInterval
	var turnOutput, timedOutput, durationMs int64
	var genOutput, genDurationMs, apiOutput int64
	var ttftSum, ttftCount int64
	var partial bool
	lastPrompt := ""
	hasUser := false
	counted := false
	for _, row := range rows {
		params, _ := row["params"].(map[string]any)
		update, _ := params["update"].(map[string]any)
		meta, _ := params["_meta"].(map[string]any)
		ms := asInt64(meta["agentTimestampMs"])
		id, _ := update["toolCallId"].(string)
		switch update["sessionUpdate"] {
		case "user_message_chunk":
			pid, _ := meta["promptId"].(string)
			if !hasUser || pid == "" || pid != lastPrompt {
				clear(starts)
				turnOutput, partial = 0, false
				tools = tools[:0]
				m.Stats.Turns++
				counted = false
			}
			hasUser = true
			lastPrompt = pid
		case "turn_completed":
			// Codex reports output (including reasoning) for model calls,
			// but only reports elapsed time for the whole turn.
			if hasUser && !partial && turnOutput > 0 && update["stop_reason"] != "incomplete" && len(starts) == 0 {
				if dt := nonToolDuration(ms-asInt64(update["elapsed_ms"]), ms, tools); dt > 0 {
					timedOutput += turnOutput
					durationMs += dt
				}
			}
			hasUser = false
		case "tool_call":
			m.Stats.Steps++
			starts[id] = ms
		case "tool_call_update":
			if update["status"] == "completed" || update["status"] == "failed" {
				if start := starts[id]; start > 0 && ms > start {
					m.Stats.ToolDurationMs += ms - start
					tools = append(tools, toolInterval{start, ms})
				}
				delete(starts, id)
			}
		case "usage_update":
			if update["incomplete"] == true {
				m.Incomplete = true
				partial = true
			}
			if update["usage"] == nil {
				continue
			}
			if ms/1000 < m.Report.From || ms/1000 > m.Report.To {
				partial = true
				continue
			}
			var usage protocol.UsageDelta
			raw, _ := json.Marshal(update["usage"])
			if json.Unmarshal(raw, &usage) != nil {
				m.Incomplete = true
				partial = true
				continue
			}
			turnOutput += usage.OutputTokens
			if usage.GenDurationMs > 0 && usage.OutputTokens > 0 {
				genOutput += usage.OutputTokens
				genDurationMs += usage.GenDurationMs
			}
			if usage.APIDurationMs > 0 && usage.OutputTokens > 0 {
				apiOutput += usage.OutputTokens
			}
			if usage.FirstTokenMs > 0 {
				ttftSum += usage.FirstTokenMs
				ttftCount++
			}
			model, _ := update["modelId"].(string)
			m.Add(model, usage, ms/1000, !counted && hasUser)
			counted = true
		}
	}
	m.SetTotals(m.Report.Total)
	switch {
	case genDurationMs > 0:
		m.Stats.TokensPerSec = float64(genOutput) * 1000 / float64(genDurationMs)
	case durationMs > 0:
		m.Stats.TokensPerSec = float64(timedOutput) * 1000 / float64(durationMs)
	case m.Stats.LLMDurationMs > 0 && apiOutput > 0:
		m.Stats.TokensPerSec = float64(apiOutput) * 1000 / float64(m.Stats.LLMDurationMs)
	}
	if ttftCount > 0 {
		m.Stats.FirstTokenAvgMs = ttftSum / ttftCount
	}
	return m, nil
}

func (current *session) metrics(ctx context.Context, cwd string, from, to int64, live bool) (protocol.Metrics, Record, error) {
	current.statsMu.Lock()
	defer current.statsMu.Unlock()
	current.mu.Lock()
	record, generation, closed := current.record, current.generation, current.closed
	usageSeq := current.usageSeq
	busy := current.active != nil || !current.compactAt.IsZero()
	reader, _ := current.peer.(protocol.LiveStats)
	current.mu.Unlock()
	if closed || cwd != "" && !protocol.SameWorkspace(cwd, record.Cwd) {
		return protocol.Metrics{}, record, missing
	}
	source := record
	statsReader, _ := current.driver.(protocol.NativeStats)
	if record.NativeReplay {
		statsReader = nil
		if archive, ok := current.driver.(protocol.ArchiveStats); ok {
			source.File, statsReader = archive.ArchiveStats(record.source(0))
		}
	}
	m, err := current.storedMetrics(ctx, source, statsReader, from, to)
	if !live {
		return m, record, err
	}
	if err != nil && reader == nil {
		return m, record, err
	}
	if m.Stats.FirstTokenAvgMs == 0 && record.TimedTurns > 0 {
		m.Stats.FirstTokenAvgMs = record.FirstTokenMs / record.TimedTurns
	}
	// An external Pi process may have advanced the file since the last
	// settled turn. Its latest branch supersedes the idle peer's snapshot.
	if !busy && current.nativeHistory != nil && current.cached != nil && current.cached.size != record.StatsBytes {
		return m, record, err
	}
	if record.Model != "" {
		m.Model = record.Model
	}
	if record.Model != "" || record.Effort != "" {
		m.Effort = record.Effort
	}
	if record.API != "" {
		m.API = record.API
	}
	if record.Context != nil {
		m.Stats.Context = record.Context
	}
	if reader != nil {
		deadline, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if rpcErr := reader.RefreshStats(deadline, &m); rpcErr != nil {
			if err != nil {
				return m, record, rpcErr
			}
			m.Incomplete = true
		}
	}
	if ctx.Err() != nil {
		return m, record, ctx.Err()
	}
	current.mu.Lock()
	defer current.mu.Unlock()
	if current.closed || (current.generation != generation && generation != 0) {
		return m, record, missing
	}
	// Native append and live delivery are independent during a turn. Only
	// publish a delta boundary when no call crossed the read and the source
	// is synchronized. A terminal refresh establishes the next baseline.
	if err == nil && current.generation == generation && usageSeq == current.usageSeq && (statsReader == nil && reader == nil || !busy && current.active == nil && current.compactAt.IsZero()) {
		m.Stats.UsageSeq = &usageSeq
	}
	m.Incomplete = m.Incomplete || err != nil
	m.Stats.UsageIsIncomplete = m.Stats.UsageIsIncomplete || m.Incomplete
	if current.record.Context == record.Context {
		current.record.Context = m.Stats.Context
	} else {
		m.Stats.Context = current.record.Context
	}
	if current.record.Model == "" {
		current.record.Model = m.Model
	}
	if current.record.Model == m.Model && current.record.Effort == "" && record.Model == "" {
		current.record.Effort = m.Effort
	}
	return m, record, nil
}

type sessionStats interface {
	SessionStats(context.Context, string, string) (*capri.Stats, error)
}

type sessionDetails interface {
	SessionDetails(context.Context, string) (any, error)
}

type sessionUsage interface {
	SessionUsage(context.Context, string) (any, error)
}

func (manager *Manager) SessionStats(ctx context.Context, cwd, id string) (*capri.Stats, error) {
	manager.discoverArchiveID(ctx, id)
	owner, err := manager.owner(id, true)
	if err != nil {
		return nil, err
	}
	reader, ok := owner.records.(sessionStats)
	if !ok || !owner.driver.Info().Capabilities[capri.SessionStats] {
		return nil, unsupported
	}
	if state := owner.state(); state != nil && cwd != "" && state.Cwd != "" && !protocol.SameWorkspace(cwd, state.Cwd) {
		return nil, missing
	}
	return reader.SessionStats(ctx, cwd, id)
}

func (current *session) SessionStats(ctx context.Context, cwd, _ string) (*capri.Stats, error) {
	m, _, err := current.metrics(ctx, cwd, 0, 0, true)
	return &m.Stats, err
}

func (manager *Manager) SessionDetails(ctx context.Context, id string) (any, error) {
	owner, err := manager.owner(id, true)
	if err != nil {
		return nil, err
	}
	reader, ok := owner.records.(sessionDetails)
	caps := owner.driver.Info().Capabilities
	if !ok || !caps[capri.SessionInfo] && !caps[capri.ContextUsageCap] {
		return nil, unsupported
	}
	return reader.SessionDetails(ctx, id)
}

func (current *session) SessionDetails(ctx context.Context, id string) (any, error) {
	m, record, err := current.metrics(ctx, "", 0, 0, true)
	if err != nil {
		return nil, err
	}
	d := capri.Details{
		SessionID: id, RuntimeID: record.Runtime, Cwd: record.Cwd, Model: m.Model,
		ModelDisplayName: current.manager.resolveModelDisplayName(current.driver, m.Model),
		ReasoningEffort:  m.Effort, APIBackend: m.API, Turns: m.Stats.Turns,
	}
	if record.NativeID != id {
		d.ConversationID = record.NativeID
	}
	if c := m.Stats.Context; c != nil {
		d.Context = &capri.ContextDetail{
			Used: c.Used, Total: c.Size, TurnCount: m.Stats.Turns, ToolCallCount: m.Stats.Steps,
			MessageCount: m.Messages, CompactionCount: m.Compactions,
			AutoCompactThresholdPercent: m.AutoCompactThresholdPercent,
			UsageCategories:             m.UsageCategories,
		}
		if c.Used != nil && c.Size > 0 {
			free := max(0, c.Size-*c.Used)
			pct := min(100, float64(*c.Used)*100/float64(c.Size))
			d.Context.FreeTokens, d.Context.UsagePct = &free, &pct
		}
	}
	return d, nil
}

func (manager *Manager) SessionUsage(ctx context.Context, id string) (any, error) {
	owner, err := manager.owner(id, true)
	if err != nil {
		return nil, err
	}
	reader, ok := owner.records.(sessionUsage)
	if !ok || !owner.driver.Info().Capabilities[capri.SessionUsage] {
		return nil, unsupported
	}
	return reader.SessionUsage(ctx, id)
}

func (current *session) SessionUsage(ctx context.Context, _ string) (any, error) {
	m, _, err := current.metrics(ctx, "", 0, 0, true)
	if err != nil {
		return nil, err
	}
	return m.Usage(), nil
}

func (current *session) applyCatalogWindow(model string, catalog capri.ModelCatalog) {
	for _, item := range catalog.AvailableModels {
		if model == "" || item.ModelID != model {
			continue
		}
		size := item.ContextWindow
		if size <= 0 {
			return
		}
		current.mu.Lock()
		defer current.mu.Unlock()
		window := &capri.ContextUsage{Size: int64(size)}
		if c := current.record.Context; c != nil {
			if c.Size > 0 {
				return
			}
			window.Used = c.Used
		}
		current.record.Context = window
		current.publish(capri.UsageEvent(window))
		return
	}
}
