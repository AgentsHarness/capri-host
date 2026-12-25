package runtime

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func modelAccess(info capri.RuntimeInfo) bool {
	return info.Available && info.Capabilities[capri.ModelCatalogCap]
}

func normalizeCatalog(data capri.ModelCatalog) capri.ModelCatalog {
	rows := make([]capri.CatalogModel, 0, len(data.AvailableModels))
	for _, row := range data.AvailableModels {
		if row.ModelID == "" {
			continue
		}
		if row.Name == "" {
			row.Name = row.ModelID
		}
		if row.SupportsReasoning != nil && !*row.SupportsReasoning {
			row.ReasoningEfforts, row.EffortOptions, row.DefaultEffort = nil, nil, ""
			if row.ModelID == data.CurrentModelID {
				data.ReasoningEffort = ""
			}
		}
		rows = append(rows, row)
	}
	data.AvailableModels = rows
	return data
}

func prepareChoice(info capri.RuntimeInfo, data capri.ModelCatalog, choice *capri.SetModelRequest) error {
	if !modelAccess(info) || !info.Capabilities[capri.ModelSwitch] || choice.ReasoningEffort != "" && !info.Capabilities[capri.ReasoningEffort] {
		return unsupported
	}
	for _, row := range data.AvailableModels {
		if row.ModelID != choice.ModelID {
			continue
		}
		if row.Available != nil && !*row.Available {
			return unsupported
		}
		level := choice.ReasoningEffort
		if level != "" && !slices.Contains(row.ReasoningEfforts, level) && !slices.ContainsFunc(row.EffortOptions, func(opt capri.EffortOption) bool { return opt.ID == level }) {
			return fmt.Errorf("%w，模型不支持所选推理强度", protocol.ErrInvalid)
		}
		if choice.ContextWindow != 0 && !slices.Contains(row.ContextWindows, int64(choice.ContextWindow)) {
			return protocol.ErrInvalid
		}
		if choice.Fast != nil && !row.SupportsFast {
			return fmt.Errorf("%w，模型不支持 Fast", protocol.ErrInvalid)
		}
		if data.Fast && !row.SupportsFast {
			choice.Fast = new(false)
		}
		return nil
	}
	return fmt.Errorf("%w，模型不在当前目录中", protocol.ErrInvalid)
}

func (manager *Manager) SetModel(ctx context.Context, id, model, effort string, window uint64) (string, error) {
	result, err := manager.SelectModel(ctx, capri.SetModelRequest{SessionID: id, ModelID: model, ReasoningEffort: effort, ContextWindow: window})
	return result.Warning, err
}

func (manager *Manager) SelectModel(ctx context.Context, choice capri.SetModelRequest) (capri.ModelResult, error) {
	var result capri.ModelResult
	id := choice.SessionID
	if id == "" || choice.ModelID == "" {
		return result, protocol.ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	owner, err := manager.resolve(id)
	if err != nil {
		return result, err
	}
	info := owner.driver.Info()
	if choice.RuntimeID != "" && choice.RuntimeID != info.ID {
		return result, missing
	}
	if !modelAccess(info) || !info.Capabilities[capri.ModelSwitch] {
		return result, unsupported
	}
	if current := owner.current; current != nil {
		current.mu.Lock()
		busy := current.manual != nil || current.compactBusyLocked()
		current.mu.Unlock()
		if busy {
			return result, protocol.ErrBusy
		}
	}
	if err := owner.restoreForWrite(ctx); err != nil {
		return result, err
	}
	peer, release, err := owner.acquireWith(ctx, openIntent{selectingModel: true})
	if err != nil {
		return result, err
	}
	defer release()
	return selectModel(ctx, peer, owner.current, info, choice, true)
}

// During creation the index is published only after the peer confirms the
// selection. A store keeps its own state, including any partial writes.
func selectModel(ctx context.Context, peer protocol.Peer, current *session, info capri.RuntimeInfo, choice capri.SetModelRequest, persist bool) (capri.ModelResult, error) {
	var result capri.ModelResult
	controller, ok := peer.(protocol.Models)
	options, withOptions := peer.(protocol.ModelOptions)
	if !ok || (choice.ContextWindow != 0 || choice.Fast != nil) && !withOptions {
		return result, unsupported
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	before, err := controller.Models(ctx)
	if err != nil {
		return result, err
	}
	if err := prepareChoice(info, normalizeCatalog(before), &choice); err != nil {
		return result, err
	}
	if current != nil {
		current.mu.Lock()
		if current.peer == nil || current.closed || current.manual != nil || current.compactBusyLocked() {
			current.mu.Unlock()
			return result, protocol.ErrBusy
		}
		current.switching = true
		current.mu.Unlock()
	}
	// Some peers implement the two settings with separate RPCs. Even a failed
	// write may have committed the first one. Never replay it to find out.
	var writeErr error
	if withOptions {
		result.Warning, writeErr = options.SetModelOptions(ctx, choice)
	} else {
		writeErr = controller.SetModel(ctx, choice.ModelID, choice.ReasoningEffort)
	}
	readCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer stop()
	after, err := controller.Models(readCtx)
	if current != nil {
		current.mu.Lock()
		defer current.mu.Unlock()
		current.switching = false
		// op prevents another attachment until this operation releases it.
		if current.peer == nil || current.closed {
			return result, protocol.ErrConflict
		}
	}
	select {
	case <-peer.Done():
		return result, protocol.ErrConflict
	default:
	}
	if err != nil {
		return result, fmt.Errorf("模型状态待确认: %w", err)
	}
	after = normalizeCatalog(after)
	result.Models = &after
	if current != nil && after.CurrentModelID != "" {
		current.applyModelLocked(after)
		current.refreshNativeSize()
		if persist && (before.CurrentModelID != after.CurrentModelID || before.ReasoningEffort != after.ReasoningEffort || before.Fast != after.Fast) {
			current.publish(capri.Event{"type": "models_update", "params": after})
		}
		if persist {
			if err := current.saveLocked(); err != nil {
				return result, err
			}
		}
	}
	if result.Warning != "" && writeErr == nil {
		// A provider may explicitly confirm a fallback in its own catalog.
		return result, nil
	}
	if writeErr != nil {
		unchanged := before.CurrentModelID == after.CurrentModelID && before.ReasoningEffort == after.ReasoningEffort
		if after.CurrentModelID != choice.ModelID || choice.ReasoningEffort == "" || unchanged {
			return result, writeErr
		}
		result.Warning = writeErr.Error()
	} else if after.CurrentModelID != choice.ModelID {
		return result, fmt.Errorf("%w，运行时未确认模型", protocol.ErrConflict)
	} else if choice.ReasoningEffort != "" && choice.ReasoningEffort != after.ReasoningEffort {
		result.Warning = "运行时未采用所选推理强度"
	} else if choice.Fast != nil && *choice.Fast != after.Fast {
		result.Warning = "运行时未采用所选 Fast 设置"
	}
	return result, nil
}

func (current *session) applyModelLocked(data capri.ModelCatalog) {
	changed := current.record.Model != data.CurrentModelID
	current.record.Model, current.record.Effort = data.CurrentModelID, data.ReasoningEffort
	if data.Fast || current.record.Fast != nil {
		current.record.Fast = new(data.Fast)
	}
	var size int64
	for _, row := range data.AvailableModels {
		if row.ModelID == data.CurrentModelID {
			size = row.ContextWindow
			break
		}
	}
	if size == 0 && !changed {
		return
	}
	window := &capri.ContextUsage{Size: size}
	if old := current.record.Context; old != nil {
		if old.Size == size {
			return
		}
		window.Used = old.Used
	}
	current.record.Context = window
	current.publish(capri.Event{"type": "usage", "used": window.Used, "size": size})
}
