package runtime

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (current *session) restoredModeLocked() *capri.ModePatch {
	provider, ok := current.driver.(protocol.RestoredMode)
	if !ok {
		return nil
	}
	mode := provider.RestoredMode(capri.ModePatch{Permission: current.record.Permission, Plan: current.record.Plan, AgentPreset: current.record.AgentPreset})
	if mode.Permission == "" && mode.AgentPreset == "" {
		return nil
	}
	return &mode
}

func (manager *Manager) RuntimeModes(ctx context.Context, req capri.RuntimeModesRequest, patch *capri.ModePatch) (capri.RuntimeModes, error) {
	var empty capri.RuntimeModes
	if req.RuntimeID == "" || patch != nil && (req.SessionID == "" || patch.Permission == "" && patch.Plan == nil && patch.AgentPreset == "") {
		return empty, protocol.ErrInvalid
	}
	driver := manager.registry.Load().drivers[req.RuntimeID]
	if driver == nil || !manager.runtimeInfo(driver).Capabilities[capri.SessionModes] {
		return empty, unsupported
	}
	if patch != nil && patch.AgentPreset != "" {
		if !manager.runtimeInfo(driver).Capabilities[capri.AgentPresetSwitch] {
			return empty, unsupported
		}
		if strings.TrimSpace(patch.AgentPreset) != patch.AgentPreset {
			return empty, protocol.ErrInvalid
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if req.SessionID == "" {
		return manager.previewModes(ctx, driver, req.Cwd)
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
		cwd := req.Cwd
		current := owner.current
		var record Record
		var saved *capri.ModePatch
		if current != nil {
			current.mu.Lock()
			record, saved = current.record, current.restoredModeLocked()
			current.mu.Unlock()
			if record.Cwd != "" {
				cwd = record.Cwd
			}
		}
		state, err := manager.previewModes(ctx, driver, cwd)
		if err != nil {
			return empty, err
		}
		state.Deferred = true
		if current == nil {
			return state, nil
		}
		if saved != nil {
			state.Permission = saved.Permission
			if saved.Plan != nil && state.Plan != nil {
				state.Plan = saved.Plan
			}
			if saved.AgentPreset != "" {
				state.AgentPreset = saved.AgentPreset
			}
		}
		if provider, ok := driver.(protocol.ModeRestorer); ok {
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
	if live && patch.AgentPreset != "" {
		if _, ok := peer.(protocol.LiveModeController); !ok {
			return capri.RuntimeModes{}, protocol.ErrBusy
		}
	}
	state, err := readModes(ctx, peer, patch, live)
	if err != nil {
		var partial *protocol.ModeWriteError
		if !errors.As(err, &partial) {
			return capri.RuntimeModes{}, err
		}
		state = partial.State
	}
	current.mu.Lock()
	defer current.mu.Unlock()
	if current.peer == nil || current.closed {
		return capri.RuntimeModes{}, protocol.ErrConflict
	}
	if source, ok := peer.(protocol.ModeOverrides); ok {
		oldPermission, oldPlan, oldPreset := current.record.Permission, current.record.Plan, current.record.AgentPreset
		overrides := source.ModeOverrides()
		current.record.Permission, current.record.Plan, current.record.AgentPreset = overrides.Permission, overrides.Plan, overrides.AgentPreset
		if persist && (err != nil || oldPermission != overrides.Permission || oldPlan != overrides.Plan || oldPreset != overrides.AgentPreset) {
			if err := current.saveLocked(); err != nil {
				current.record.Permission, current.record.Plan, current.record.AgentPreset = oldPermission, oldPlan, oldPreset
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
	return state, err
}

func readModes(ctx context.Context, peer protocol.Peer, patch capri.ModePatch, live bool) (capri.RuntimeModes, error) {
	var state capri.RuntimeModes
	var err error
	if live {
		if controller, ok := peer.(protocol.LiveModeController); ok {
			state, err = controller.SetLiveModes(ctx, patch)
		} else if patch.AgentPreset != "" {
			return state, protocol.ErrBusy
		} else if controller, ok := peer.(protocol.LivePermissionController); ok {
			state, err = controller.SetLivePermission(ctx, patch.Permission)
		} else {
			return state, protocol.ErrBusy
		}
	} else if controller, ok := peer.(protocol.ModeController); ok {
		state, err = controller.Modes(ctx, patch)
	} else {
		return capri.RuntimeModes{}, unsupported
	}
	if err != nil {
		return capri.RuntimeModes{}, err
	}
	if patch.Permission != "" && state.Permission != patch.Permission ||
		patch.Plan != nil && (state.Plan == nil || *patch.Plan != *state.Plan) ||
		patch.AgentPreset != "" && state.AgentPreset != patch.AgentPreset {
		return capri.RuntimeModes{}, protocol.ErrConflict
	}
	select {
	case <-peer.Done():
		return capri.RuntimeModes{}, protocol.ErrConflict
	default:
		return state, nil
	}
}
