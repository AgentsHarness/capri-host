package runtime

import (
	"context"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (current *session) restoredModeLocked() *capri.ModePatch {
	provider, ok := current.driver.(protocol.RestoredMode)
	if !ok {
		return nil
	}
	mode := provider.RestoredMode(capri.ModePatch{Permission: current.record.Permission, Plan: current.record.Plan})
	if mode.Permission == "" {
		return nil
	}
	return &mode
}

func (manager *Manager) RuntimeModes(ctx context.Context, req capri.RuntimeModesRequest, patch *capri.ModePatch) (capri.RuntimeModes, error) {
	var empty capri.RuntimeModes
	if req.RuntimeID == "" || patch != nil && (req.SessionID == "" || patch.Permission == "" && patch.Plan == nil) {
		return empty, protocol.ErrInvalid
	}
	driver := manager.registry.Load().drivers[req.RuntimeID]
	if driver == nil || !manager.runtimeInfo(driver).Capabilities[capri.SessionModes] {
		return empty, unsupported
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if req.SessionID == "" {
		return manager.previewModes(ctx, driver)
	}
	owner, err := manager.resolve(req.SessionID)
	if err != nil {
		return empty, err
	}
	if owner.driver.Info().ID != req.RuntimeID {
		return empty, missing
	}
	if patch == nil {
		peer, release, err := owner.inspect(ctx)
		if err != nil {
			return empty, err
		}
		defer release()
		if peer != nil {
			state, err := readModes(ctx, peer, capri.ModePatch{}, false)
			if err == nil {
				manager.rememberPreview(driver, nil, &state)
			}
			return state, err
		}
		state, err := manager.previewModes(ctx, driver)
		if err != nil {
			return empty, err
		}
		state.Deferred = true
		current := owner.current
		if current == nil {
			return state, nil
		}
		current.mu.Lock()
		record, saved := current.record, current.restoredModeLocked()
		current.mu.Unlock()
		if saved != nil {
			state.Permission = saved.Permission
			if saved.Plan != nil && state.Plan != nil {
				state.Plan = saved.Plan
			}
		}
		if provider, ok := driver.(interface {
			RestoreModes(context.Context, protocol.HistorySource, *capri.RuntimeModes)
		}); ok {
			provider.RestoreModes(ctx, record.source(0), &state)
		}
		return state, nil
	}
	peer, release, err := owner.acquire(ctx)
	if err != nil {
		return empty, err
	}
	defer release()
	if current := owner.current; current != nil {
		return current.applyModes(ctx, peer, *patch, true)
	}
	return readModes(ctx, peer, *patch, false)
}

func (current *session) applyModes(ctx context.Context, peer protocol.Peer, patch capri.ModePatch, persist bool) (capri.RuntimeModes, error) {
	current.mu.Lock()
	live := current.active != nil
	blocked := current.manual != nil || !current.compactAt.IsZero() || current.replying != 0 || current.settling || current.cancelSettled ||
		!live && (len(current.pending) > 0 || len(current.queue) > 0)
	current.mu.Unlock()
	if blocked || live && patch.Plan != nil {
		return capri.RuntimeModes{}, protocol.ErrBusy
	}
	state, err := readModes(ctx, peer, patch, live)
	if err != nil {
		return capri.RuntimeModes{}, err
	}
	current.mu.Lock()
	defer current.mu.Unlock()
	if current.peer == nil || current.closed {
		return capri.RuntimeModes{}, protocol.ErrConflict
	}
	if source, ok := peer.(protocol.ModeOverrides); ok {
		oldPermission, oldPlan := current.record.Permission, current.record.Plan
		overrides := source.ModeOverrides()
		current.record.Permission, current.record.Plan = overrides.Permission, overrides.Plan
		if persist && (oldPermission != overrides.Permission || oldPlan != overrides.Plan) {
			if err := current.saveLocked(); err != nil {
				current.record.Permission, current.record.Plan = oldPermission, oldPlan
				detached := current.detachLocked("模式设置保存失败")
				current.mu.Unlock()
				detached.Close()
				current.mu.Lock()
				return capri.RuntimeModes{}, err
			}
		}
	}
	if persist {
		current.publish(capri.Event{"type": "modes_update", "modes": state})
	}
	return state, nil
}

func readModes(ctx context.Context, peer protocol.Peer, patch capri.ModePatch, live bool) (capri.RuntimeModes, error) {
	var state capri.RuntimeModes
	var err error
	if live {
		controller, ok := peer.(protocol.LivePermissionController)
		if !ok {
			return state, protocol.ErrBusy
		}
		state, err = controller.SetLivePermission(ctx, patch.Permission)
	} else if controller, ok := peer.(protocol.ModeController); ok {
		state, err = controller.Modes(ctx, patch)
	} else {
		return capri.RuntimeModes{}, unsupported
	}
	if err != nil {
		return capri.RuntimeModes{}, err
	}
	if patch.Permission != "" && state.Permission != patch.Permission || patch.Plan != nil && (state.Plan == nil || *patch.Plan != *state.Plan) {
		return capri.RuntimeModes{}, protocol.ErrConflict
	}
	select {
	case <-peer.Done():
		return capri.RuntimeModes{}, protocol.ErrConflict
	default:
		return state, nil
	}
}
