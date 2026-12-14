package runtime

import (
	"context"
	"path/filepath"
	"sort"
	"time"

	"github.com/AgentsHarness/capri-host/internal/gitinfo"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (manager *Manager) RuntimeModels(ctx context.Context, kind, id string) (capri.ModelCatalog, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if id == "" {
		driver := manager.drivers[kind]
		if probe, ok := driver.(protocol.ModelPreviewer); ok && driver.Info().Available && driver.Info().Capabilities[capri.ModelPreview] {
			data, err := probe.Preview(ctx)
			return normalizeCatalog(data), err
		}
		return capri.ModelCatalog{}, unsupported
	}
	current, managed := manager.lookup(id)
	if !managed {
		if kind != "" && kind != manager.native.Info().ID {
			return capri.ModelCatalog{}, missing
		}
		if !manager.native.HasSession(id) {
			return capri.ModelCatalog{}, missing
		}
		if !modelAccess(manager.native.Info()) {
			return capri.ModelCatalog{}, unsupported
		}
		peer, _, err := manager.native.Open(ctx, protocol.OpenOptions{ID: id, NativeID: id}, protocol.Sink{})
		if err != nil {
			return capri.ModelCatalog{}, err
		}
		controller, ok := peer.(protocol.Models)
		if !ok {
			return capri.ModelCatalog{}, unsupported
		}
		data, err := controller.Models(ctx)
		return normalizeCatalog(data), err
	}
	if current == nil {
		return capri.ModelCatalog{}, missing
	}
	current.op.Lock()
	defer current.endOp()
	current.mu.Lock()
	controller, ok := current.peer.(protocol.Models)
	record := current.record
	current.mu.Unlock()
	if kind != "" && kind != record.Runtime {
		return capri.ModelCatalog{}, missing
	}
	info := manager.drivers[record.Runtime].Info()
	if !modelAccess(info) {
		return capri.ModelCatalog{}, unsupported
	}
	if !ok {
		if probe, ok := manager.drivers[record.Runtime].(protocol.ModelPreviewer); ok && info.Capabilities[capri.ModelPreview] && current.nativeHistory != nil {
			models, err := probe.Preview(ctx)
			if err != nil {
				return capri.ModelCatalog{}, err
			}
			if record.Model == "" || record.Context == nil {
				if m, _, err := current.metrics(ctx, "", 0, 0, true); err == nil {
					record.Model, record.Effort = m.Model, m.Effort
				}
			}
			models.CurrentModelID, models.ReasoningEffort = record.Model, record.Effort
			models = normalizeCatalog(models)
			current.applyCatalogWindow(record.Model, models)
			return models, nil
		}
		if err := current.open(ctx); err != nil {
			return capri.ModelCatalog{}, err
		}
		current.mu.Lock()
		controller, ok = current.peer.(protocol.Models)
		current.mu.Unlock()
		if !ok {
			return capri.ModelCatalog{}, unsupported
		}
	}
	current.mu.Lock()
	generation := current.generation
	current.mu.Unlock()
	data, err := controller.Models(ctx)
	data = normalizeCatalog(data)
	if err == nil && data.CurrentModelID != "" {
		current.mu.Lock()
		defer current.mu.Unlock()
		if current.generation != generation || current.peer == nil {
			return capri.ModelCatalog{}, protocol.ErrConflict
		}
		current.applyModelLocked(data)
	}
	return data, err
}

func (manager *Manager) SessionInfo(id string) *capri.Info {
	current, managed := manager.lookup(id)
	if !managed {
		info := manager.native.SessionInfo(id)
		if info != nil {
			info.RuntimeID = manager.native.Info().ID
		}
		return info
	}
	if current == nil {
		return nil
	}
	state, _, _ := current.snapshot()
	host := manager.hostStatus()
	current.mu.Lock()
	model := current.record.Model
	current.mu.Unlock()
	info := &capri.Info{SessionID: id, RuntimeID: state.RuntimeID, Title: state.Title, Cwd: state.Cwd,
		Busy: state.Busy, UpdatedAt: state.UpdatedAt, State: state.State(), HostID: host.HostID, HostName: host.HostName, HomeDir: host.HomeDir,
		Model: &capri.ModelInfo{ModelID: model, ReasoningEffort: state.ReasoningEffort}}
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
		if state == nil || (cwd != "" && filepath.Clean(cwd) != filepath.Clean(state.Cwd)) {
			return nil, missing
		}
		cwd = state.Cwd
	}
	if !filepath.IsAbs(cwd) {
		return nil, protocol.ErrInvalid
	}
	return gitinfo.Local(cwd), nil
}

// WorkspaceSummaries combines the native catalog and host-indexed sessions.
// A nil limit requests grouping by working directory.
func (manager *Manager) WorkspaceSummaries(ctx context.Context, limit *int) (any, error) {
	rows := manager.list("")
	var base any
	if manager.native != nil {
		var err error
		base, err = manager.native.WorkspaceSummaries(ctx, limit)
		if len(rows) == 0 {
			return base, err
		}
		if err != nil && manager.native.Snapshot().Ready {
			return nil, err
		}
	}
	if limit != nil {
		return recentSummaries(base, rows, *limit), nil
	}
	payload, _ := base.(map[string]any)
	if wrapped, ok := payload["result"].(map[string]any); ok {
		payload = wrapped
	}
	all, _ := payload["all_sessions"].(map[string]any)
	if all == nil {
		all = map[string]any{}
	}
	for _, row := range rows {
		group, _ := all[row.Cwd].([]any)
		all[row.Cwd] = append(group, summary(row))
	}
	return map[string]any{"all_sessions": all}, nil
}

func summary(row capri.SessionState) map[string]any {
	return map[string]any{"info": map[string]any{"id": row.SessionID, "cwd": row.Cwd}, "session_summary": row.Title, "updated_at": row.UpdatedAt, "runtimeId": row.RuntimeID}
}

func recentSummaries(base any, rows []capri.SessionState, limit int) []any {
	if wrapped, ok := base.(map[string]any); ok {
		base = wrapped["result"]
	}
	existing, _ := base.([]any)
	merged := make([]any, 0, len(existing)+len(rows))
	merged = append(merged, existing...)
	for _, row := range rows {
		merged = append(merged, summary(row))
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
	sort.SliceStable(merged, func(left, right int) bool { return activity(merged[left]).After(activity(merged[right])) })
	return merged[:max(0, min(limit, len(merged)))]
}

func (manager *Manager) SessionCommands(ctx context.Context, id string) ([]protocol.Command, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	current, managed := manager.lookup(id)
	if !managed {
		if !manager.native.HasSession(id) {
			return nil, missing
		}
		if info := manager.native.Info(); !info.Available || !info.Capabilities[capri.Commands] {
			return nil, unsupported
		}
		peer, _, err := manager.native.Open(ctx, protocol.OpenOptions{ID: id, NativeID: id}, protocol.Sink{})
		if err != nil {
			return nil, err
		}
		return readCommands(ctx, peer)
	}
	if current == nil {
		return nil, missing
	}
	state, _, _ := current.snapshot()
	if info := manager.drivers[state.RuntimeID].Info(); !info.Available || !info.Capabilities[capri.Commands] {
		return nil, unsupported
	}
	current.op.Lock()
	defer current.endOp()
	if err := current.open(ctx); err != nil {
		return nil, err
	}
	current.mu.Lock()
	peer := current.peer
	current.mu.Unlock()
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
