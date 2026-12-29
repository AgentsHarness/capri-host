package runtime

import (
	"context"
	"path/filepath"
	"slices"
	"time"

	"github.com/AgentsHarness/capri-host/internal/gitinfo"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (manager *Manager) RuntimeModels(ctx context.Context, kind, id string) (capri.ModelCatalog, error) {
	return manager.readModels(ctx, kind, id, false)
}

func (manager *Manager) readModels(ctx context.Context, kind, id string, sending bool) (capri.ModelCatalog, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if id == "" {
		driver := manager.registry.Load().drivers[kind]
		if _, ok := driver.(protocol.ModelPreviewer); ok && driver.Info().Available && driver.Info().Capabilities[capri.ModelPreview] {
			return manager.previewModels(ctx, driver)
		}
		return capri.ModelCatalog{}, unsupported
	}
	owner, err := manager.resolve(id)
	if err != nil {
		return capri.ModelCatalog{}, err
	}
	info := owner.driver.Info()
	if kind != "" && kind != info.ID {
		return capri.ModelCatalog{}, missing
	}
	if !modelAccess(info) {
		return capri.ModelCatalog{}, unsupported
	}
	acquire := owner.inspect
	if sending {
		if err := owner.restoreForWrite(ctx); err != nil {
			return capri.ModelCatalog{}, err
		}
		acquire = owner.acquire
	}
	peer, release, err := acquire(ctx)
	if err != nil {
		return capri.ModelCatalog{}, err
	}
	defer release()
	if peer == nil {
		if _, ok := owner.driver.(protocol.ModelPreviewer); !ok || !info.Capabilities[capri.ModelPreview] {
			return capri.ModelCatalog{}, unsupported
		}
		models, err := manager.previewModels(ctx, owner.driver)
		if err != nil {
			return capri.ModelCatalog{}, err
		}
		models.Deferred = true
		if current := owner.current; current != nil {
			current.restoreCatalog(ctx, &models)
		} else if state := owner.state(); state != nil {
			models.CurrentModelID, models.ReasoningEffort = state.CurrentModelID, state.ReasoningEffort
		}
		return normalizeCatalog(models), nil
	}
	controller, ok := peer.(protocol.Models)
	if !ok {
		return capri.ModelCatalog{}, unsupported
	}
	data, err := controller.Models(ctx)
	data = normalizeCatalog(data)
	if err == nil && len(data.AvailableModels) > 0 {
		manager.rememberPreview(owner.driver, &data, nil)
	}
	if err == nil && data.CurrentModelID != "" {
		select {
		case <-peer.Done():
			return capri.ModelCatalog{}, protocol.ErrConflict
		default:
		}
		if current := owner.current; current != nil {
			current.mu.Lock()
			defer current.mu.Unlock()
			if current.peer == nil || current.closed {
				return capri.ModelCatalog{}, protocol.ErrConflict
			}
			current.applyModelLocked(data)
		}
	}
	return data, err
}

func (current *session) restoreCatalog(ctx context.Context, models *capri.ModelCatalog) {
	current.mu.Lock()
	record := current.record
	current.mu.Unlock()
	if current.nativeHistory != nil && (record.Model == "" || record.Context == nil) {
		if m, _, err := current.metrics(ctx, "", 0, 0, true); err == nil && m.Model != "" {
			record.Model, record.Effort = m.Model, m.Effort
		}
	}
	if provider, ok := current.driver.(protocol.SessionControls); ok && record.NativeID != "" {
		if restored, _ := provider.RestoreControls(ctx, record.source(0)); restored.CurrentModelID != "" {
			record.Model, record.Effort = restored.CurrentModelID, restored.ReasoningEffort
		}
	}
	models.CurrentModelID, models.ReasoningEffort = record.Model, record.Effort
	models.Fast = record.Fast != nil && *record.Fast
	current.applyCatalogWindow(record.Model, *models)
}

type sessionInfo interface {
	SessionInfo(string) *capri.Info
}

func (manager *Manager) SessionInfo(id string) *capri.Info {
	owner, err := manager.resolve(id)
	if err != nil {
		return nil
	}
	provider, ok := owner.records.(sessionInfo)
	if !ok || !owner.driver.Info().Capabilities[capri.SessionInfo] {
		return nil
	}
	info := provider.SessionInfo(id)
	if info == nil || info.SessionID != id {
		return nil
	}
	result := *info
	result.RuntimeID = owner.driver.Info().ID
	return &result
}

func (current *session) SessionInfo(id string) *capri.Info {
	manager := current.manager
	state, _, _ := current.snapshot()
	host := manager.hostStatus()
	info := &capri.Info{SessionID: id, RuntimeID: state.RuntimeID, Title: state.Title, Cwd: state.Cwd,
		Busy: state.Busy, UpdatedAt: state.UpdatedAt, State: state.State(), HostID: host.HostID, HostName: host.HostName, HomeDir: host.HomeDir,
		Model: &capri.ModelInfo{
			ModelID:         state.CurrentModelID,
			Name:            manager.resolveModelDisplayName(current.driver, state.CurrentModelID),
			ReasoningEffort: state.ReasoningEffort,
		}}
	if c := state.Context; c != nil {
		info.ContextSize, info.Model.ContextWindow = c.Size, c.Size
		if c.Used != nil {
			info.ContextUsed = *c.Used
		}
	}
	git := gitinfo.Local(state.Cwd)
	info.GitBranch, _ = git["branch"].(string)
	info.GitWorktree, _ = git["isWorktree"].(bool)
	info.GitMainRepo, _ = git["mainRepo"].(string)
	return info
}

func (manager *Manager) GitInfo(_ context.Context, id, cwd string) (map[string]any, error) {
	if id != "" {
		state := manager.SessionStateOf(id)
		if state == nil || (cwd != "" && !protocol.SameWorkspace(cwd, state.Cwd)) {
			return nil, missing
		}
		cwd = state.Cwd
	}
	if !filepath.IsAbs(cwd) {
		return nil, protocol.ErrInvalid
	}
	return gitinfo.Local(cwd), nil
}

func summary(row capri.SessionState) map[string]any {
	return map[string]any{
		"info":            map[string]any{"id": row.SessionID, "cwd": protocol.NormalizePath(row.Cwd)},
		"session_summary": row.Title, "updated_at": row.UpdatedAt, "runtimeId": row.RuntimeID,
		"current_model_id": row.CurrentModelID, "reasoning_effort": row.ReasoningEffort,
	}
}

func recentSummaries(base any, rows []capri.SessionState, limit int) []any {
	if wrapped, ok := base.(map[string]any); ok {
		base = wrapped["result"]
	}
	existing, _ := base.([]any)
	limit = max(0, min(limit, len(existing)+len(rows)))
	if limit == 0 {
		return []any{}
	}
	activity := func(raw any) time.Time {
		item, _ := raw.(map[string]any)
		for _, key := range []string{"last_active_at", "updated_at", "updatedAt"} {
			if text, ok := item[key].(string); ok {
				if stamp, err := time.Parse(time.RFC3339Nano, text); err == nil {
					return stamp
				}
			}
		}
		return time.Time{}
	}
	// Parse each timestamp once and materialize only the selected rows.
	// Stable ordering puts existing catalog items first in a tie.
	type candidate struct {
		stamp time.Time
		index int
	}
	order := make([]candidate, 0, len(existing)+len(rows))
	for i, item := range existing {
		order = append(order, candidate{activity(item), i})
	}
	for i := range rows {
		stamp, _ := time.Parse(time.RFC3339Nano, rows[i].UpdatedAt)
		order = append(order, candidate{stamp, len(existing) + i})
	}
	slices.SortStableFunc(order, func(a, b candidate) int { return b.stamp.Compare(a.stamp) })
	merged := make([]any, 0, limit)
	for _, item := range order[:limit] {
		if item.index < len(existing) {
			merged = append(merged, existing[item.index])
		} else {
			merged = append(merged, summary(rows[item.index-len(existing)]))
		}
	}
	return merged
}

func (manager *Manager) SessionCommands(ctx context.Context, id string) ([]protocol.Command, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	owner, err := manager.resolve(id)
	if err != nil {
		return nil, err
	}
	if info := owner.driver.Info(); !info.Available || !info.Capabilities[capri.Commands] {
		return nil, unsupported
	}
	peer, release, err := owner.inspect(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	if peer == nil {
		return []protocol.Command{}, nil
	}
	return readCommands(ctx, peer)
}

func readCommands(ctx context.Context, peer protocol.Peer) ([]protocol.Command, error) {
	commands, ok := peer.(protocol.Commands)
	if !ok {
		return nil, unsupported
	}
	items, err := commands.Commands(ctx)
	if err != nil {
		return nil, err
	}
	select {
	case <-peer.Done():
		return nil, protocol.ErrConflict
	default:
		return protocol.PublicCommands(items), ctx.Err()
	}
}
