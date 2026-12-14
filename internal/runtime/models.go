package runtime

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Older drivers advertised only modelSwitch. An explicit read denial wins.
func modelAccess(info capri.RuntimeInfo) bool {
	read, declared := info.Capabilities[capri.ModelCatalogCap]
	return info.Available && (read || !declared && info.Capabilities[capri.ModelSwitch])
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

func validateChoice(info capri.RuntimeInfo, data capri.ModelCatalog, choice capri.SetModelRequest) error {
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
	current, managed := manager.lookup(id)
	if !managed {
		data, err := manager.RuntimeModels(ctx, choice.RuntimeID, id)
		if err != nil {
			return result, err
		}
		if err = validateChoice(manager.native.Info(), data, choice); err != nil {
			return result, err
		}
		result.Warning, err = manager.native.SetModel(ctx, id, choice.ModelID, choice.ReasoningEffort, choice.ContextWindow)
		if err != nil {
			return result, err
		}
		data, err = manager.RuntimeModels(ctx, choice.RuntimeID, id)
		if err != nil {
			return result, err
		}
		result.Models = &data
		return result, nil
	}
	if current == nil {
		return result, missing
	}
	current.mu.Lock()
	kind := current.record.Runtime
	busy := current.manual != nil || current.compactBusyLocked()
	current.mu.Unlock()
	if choice.RuntimeID != "" && choice.RuntimeID != kind {
		return result, missing
	}
	if busy {
		return result, protocol.ErrBusy
	}
	info := manager.drivers[kind].Info()
	if !modelAccess(info) || !info.Capabilities[capri.ModelSwitch] || choice.ContextWindow != 0 {
		return result, unsupported
	}
	current.op.Lock()
	defer current.endOp()
	if err := current.open(ctx); err != nil {
		return result, err
	}
	return current.selectModel(ctx, info, choice, true)
}

// Called with op held. During creation the index is published only after
// the peer has confirmed the selection, so a failed choice leaves no draft.
func (current *session) selectModel(ctx context.Context, info capri.RuntimeInfo, choice capri.SetModelRequest, persist bool) (capri.ModelResult, error) {
	var result capri.ModelResult
	if choice.ContextWindow != 0 {
		return result, unsupported
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	current.mu.Lock()
	controller, ok := current.peer.(protocol.Models)
	generation := current.generation
	busy := current.manual != nil || current.compactBusyLocked()
	current.mu.Unlock()
	if busy {
		return result, protocol.ErrBusy
	}
	if !ok {
		return result, unsupported
	}
	before, err := controller.Models(ctx)
	if err != nil {
		return result, err
	}
	if err := validateChoice(info, normalizeCatalog(before), choice); err != nil {
		return result, err
	}
	current.mu.Lock()
	if current.generation != generation || current.manual != nil || current.compactBusyLocked() {
		current.mu.Unlock()
		return result, protocol.ErrBusy
	}
	current.switching = true
	current.mu.Unlock()
	// Some peers implement the two settings with separate RPCs. Even a failed
	// write may have committed the first one. Never replay it to find out.
	writeErr := controller.SetModel(ctx, choice.ModelID, choice.ReasoningEffort)
	readCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer stop()
	after, err := controller.Models(readCtx)
	current.mu.Lock()
	defer current.mu.Unlock()
	current.switching = false
	if current.generation != generation {
		return result, protocol.ErrConflict
	}
	if err != nil {
		return result, fmt.Errorf("模型状态待确认: %w", err)
	}
	after = normalizeCatalog(after)
	result.Models = &after
	if after.CurrentModelID != "" {
		current.applyModelLocked(after)
		current.refreshNativeSize()
		if persist && (before.CurrentModelID != after.CurrentModelID || before.ReasoningEffort != after.ReasoningEffort) {
			current.publish(capri.Event{"type": "models_update", "params": after})
		}
		if persist {
			if err := current.saveLocked(); err != nil {
				return result, err
			}
		}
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
	}
	return result, nil
}

func (current *session) applyModelLocked(data capri.ModelCatalog) {
	changed := current.record.Model != data.CurrentModelID
	current.record.Model, current.record.Effort = data.CurrentModelID, data.ReasoningEffort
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
