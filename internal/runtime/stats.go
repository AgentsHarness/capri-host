package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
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
	metrics  protocol.Metrics
}

func (current *session) storedMetrics(ctx context.Context, record Record, from, to int64) (protocol.Metrics, error) {
	driver, native := current.manager.drivers[record.Runtime].(protocol.NativeStats)
	path := record.File
	if current.nativeHistory != nil && path == "" {
		return protocol.NewMetrics(from, to), nil
	}
	if current.nativeHistory == nil && (!native || path == "") {
		path = filepath.Join(current.manager.dir, record.ID+".jsonl")
		native = false
	}
	info, err := os.Stat(path)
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
	if cached := current.cached; from == 0 && to == 0 && cached != nil && cached.path == path && cached.size == size && cached.modified.Equal(info.ModTime()) {
		return cached.metrics, nil
	}
	var m protocol.Metrics
	if native {
		m, err = driver.Statistics(ctx, record.source(size), from, to)
	} else {
		m, err = current.historyMetrics(ctx, from, to)
	}
	if err == nil && from == 0 && to == 0 {
		current.cached = &metricsCache{path, size, info.ModTime(), m}
	}
	return m, err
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
	lastPrompt := ""
	hasUser := false
	counted := false
	for _, row := range rows {
		params, _ := row["params"].(map[string]any)
		update, _ := params["update"].(map[string]any)
		meta, _ := params["_meta"].(map[string]any)
		stamp, _ := meta["agentTimestampMs"].(float64)
		ms := int64(stamp)
		id, _ := update["toolCallId"].(string)
		switch update["sessionUpdate"] {
		case "user_message_chunk":
			hasUser = true
			pid, _ := meta["promptId"].(string)
			if pid == "" || pid != lastPrompt {
				m.Stats.Turns++
				counted = false
			}
			lastPrompt = pid
		case "turn_completed":
			hasUser = false
		case "tool_call":
			m.Stats.Steps++
			starts[id] = ms
		case "tool_call_update":
			if update["status"] == "completed" || update["status"] == "failed" {
				if start := starts[id]; start > 0 && ms > start {
					m.Stats.ToolDurationMs += ms - start
				}
				delete(starts, id)
			}
		case "usage_update":
			if update["usage"] == nil || ms/1000 < m.Report.From || ms/1000 > m.Report.To {
				continue
			}
			var usage protocol.UsageDelta
			raw, _ := json.Marshal(update["usage"])
			if json.Unmarshal(raw, &usage) != nil {
				m.Incomplete = true
				continue
			}
			model, _ := update["modelId"].(string)
			m.Add(model, usage, ms/1000, !counted && hasUser)
			counted = true
		}
	}
	m.SetTotals(m.Report.Total)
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
	if closed || cwd != "" && filepath.Clean(cwd) != record.Cwd {
		return protocol.Metrics{}, record, missing
	}
	m, err := current.storedMetrics(ctx, record, from, to)
	if !live {
		return m, record, err
	}
	if err != nil && reader == nil {
		return m, record, err
	}
	if record.TimedTurns > 0 {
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
	if current.closed || current.generation != generation {
		return m, record, missing
	}
	// Native append and live delivery are independent during a turn. Only
	// publish a delta boundary when no call crossed the read and the source
	// is synchronized. A terminal refresh establishes the next baseline.
	_, nativeStats := current.manager.drivers[record.Runtime].(protocol.NativeStats)
	if err == nil && usageSeq == current.usageSeq && (!nativeStats && reader == nil || !busy && current.active == nil && current.compactAt.IsZero()) {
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

func (manager *Manager) SessionStats(ctx context.Context, cwd, id string) (*capri.Stats, error) {
	current, managed := manager.lookup(id)
	if !managed {
		if enabled, declared := manager.native.Info().Capabilities[capri.SessionStats]; declared && !enabled {
			return nil, unsupported
		}
		if state := manager.native.SessionStateOf(id); state != nil && state.Cwd != "" && filepath.Clean(cwd) != filepath.Clean(state.Cwd) {
			return nil, missing
		}
		return manager.native.SessionStats(ctx, cwd, id)
	}
	if current == nil {
		return nil, missing
	}
	state, _, _ := current.snapshot()
	if enabled, declared := manager.drivers[state.RuntimeID].Info().Capabilities[capri.SessionStats]; declared && !enabled {
		return nil, unsupported
	}
	m, _, err := current.metrics(ctx, cwd, 0, 0, true)
	return &m.Stats, err
}

func (manager *Manager) SessionDetails(ctx context.Context, id string) (any, error) {
	current, managed := manager.lookup(id)
	if !managed {
		return manager.native.SessionDetails(ctx, id)
	}
	if current == nil {
		return nil, missing
	}
	state, _, _ := current.snapshot()
	caps := manager.drivers[state.RuntimeID].Info().Capabilities
	if enabled, declared := caps[capri.SessionInfo]; declared && !enabled && !caps[capri.ContextUsageCap] {
		return nil, unsupported
	}
	m, record, err := current.metrics(ctx, "", 0, 0, true)
	if err != nil {
		return nil, err
	}
	d := capri.Details{SessionID: id, RuntimeID: record.Runtime, Cwd: record.Cwd, Model: m.Model, ReasoningEffort: m.Effort, APIBackend: m.API, Turns: m.Stats.Turns}
	if record.NativeID != id {
		d.ConversationID = record.NativeID
	}
	if c := m.Stats.Context; c != nil {
		d.Context = &capri.ContextDetail{Used: c.Used, Total: c.Size, TurnCount: m.Stats.Turns, ToolCallCount: m.Stats.Steps, MessageCount: m.Messages, CompactionCount: m.Compactions}
		if c.Used != nil && c.Size > 0 {
			free := max(0, c.Size-*c.Used)
			pct := min(100, float64(*c.Used)*100/float64(c.Size))
			d.Context.FreeTokens, d.Context.UsagePct = &free, &pct
		}
	}
	return d, nil
}

func (manager *Manager) SessionUsage(ctx context.Context, id string) (any, error) {
	current, managed := manager.lookup(id)
	if !managed {
		if !manager.native.Info().Capabilities[capri.SessionUsage] {
			return nil, unsupported
		}
		return manager.native.SessionUsage(ctx, id)
	}
	if current == nil {
		return nil, missing
	}
	state, _, _ := current.snapshot()
	if !manager.drivers[state.RuntimeID].Info().Capabilities[capri.SessionUsage] {
		return nil, unsupported
	}
	m, _, err := current.metrics(ctx, "", 0, 0, true)
	if err != nil {
		return nil, err
	}
	return m.Usage(), nil
}

func (manager *Manager) UsageReport(ctx context.Context, cwd, id string, from, to int64) (*capri.UsageReport, error) {
	selected, managed := manager.lookup(id)
	if id != "" && cwd == "" {
		return nil, protocol.ErrInvalid
	}
	if id != "" && managed && selected == nil {
		return nil, missing
	}
	report := capri.NewUsageReport(from, to)
	if manager.native != nil && (!managed || id == "") {
		if id != "" {
			if state := manager.native.SessionStateOf(id); state != nil && state.Cwd != "" && filepath.Clean(cwd) != filepath.Clean(state.Cwd) {
				return nil, missing
			}
		}
		native, err := manager.native.UsageReport(ctx, cwd, id, report.From, report.To)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if id != "" {
			return native, err
		}
		if err != nil {
			report.UsageIsIncomplete = true
		} else {
			report.Merge(native)
		}
	}
	for _, current := range manager.all() {
		if selected != nil && selected != current {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		state, _, _ := current.snapshot()
		if cwd != "" && filepath.Clean(cwd) != state.Cwd {
			if selected != nil {
				return nil, missing
			}
			continue
		}
		if !manager.drivers[state.RuntimeID].Info().Capabilities[capri.SessionUsage] {
			if selected != nil {
				return nil, unsupported
			}
			report.UsageIsIncomplete = true
			continue
		}
		m, _, err := current.metrics(ctx, cwd, report.From, report.To, false)
		if err != nil {
			if selected != nil {
				return nil, err
			}
			report.UsageIsIncomplete = true
			continue
		}
		report.UsageIsIncomplete = report.UsageIsIncomplete || m.Incomplete
		if m.Report != nil {
			report.Merge(m.Report)
		}
	}
	return report, ctx.Err()
}

// Restored sessions may predate persisted window sizes. Only use an exact
// match from the already-requested model catalog, never its first/default row.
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
		current.publish(capri.Event{"type": "usage", "used": window.Used, "size": window.Size})
		return
	}
}
