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
	driver := manager.drivers[req.RuntimeID]
	if driver == nil || !manager.runtimeInfo(driver).Capabilities[capri.SessionModes] {
		return empty, unsupported
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if req.SessionID == "" {
		return driver.(protocol.ModePreviewer).PreviewModes(ctx)
	}
	owner, err := manager.resolve(req.SessionID)
	if err != nil {
		return empty, err
	}
	if owner.driver.Info().ID != req.RuntimeID {
		return empty, missing
	}
	peer, release, err := owner.acquire(ctx)
	if err != nil {
		return empty, err
	}
	defer release()
	if patch == nil {
		return readModes(ctx, peer, capri.ModePatch{})
	}
	if current := owner.current; current != nil {
		current.mu.Lock()
		busy := current.compactBusyLocked() || current.manual != nil || current.replying != 0
		current.mu.Unlock()
		if busy {
			return empty, protocol.ErrBusy
		}
		return current.applyModes(ctx, peer, *patch, true)
	}
	return readModes(ctx, peer, *patch)
}

func (current *session) applyModes(ctx context.Context, peer protocol.Peer, patch capri.ModePatch, persist bool) (capri.RuntimeModes, error) {
	state, err := readModes(ctx, peer, patch)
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

func readModes(ctx context.Context, peer protocol.Peer, patch capri.ModePatch) (capri.RuntimeModes, error) {
	controller, ok := peer.(protocol.ModeController)
	if !ok {
		return capri.RuntimeModes{}, unsupported
	}
	state, err := controller.Modes(ctx, patch)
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
