package runtime

import (
	"context"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// CheckInput uses the session owner and current model, including the peer's
// negotiated image support. Text-only prompts never need a catalog query.
func (m *Manager) CheckInput(ctx context.Context, id string, blocks []capri.ContentBlock) error {
	images, shell, skill := false, false, false
	for _, block := range blocks {
		if block["type"] == "skill" {
			// No client-selected file may enter the transcript or queue. The
			// runtime resolves the opaque selector just before each native call.
			name, _ := block["name"].(string)
			selector, _ := block["id"].(string)
			if len(block) != 3 || name == "" || selector == "" {
				return protocol.ErrInvalid
			}
			skill = true
		}
		if block["type"] == "image" {
			images = true
		}
		meta, _ := block["_meta"].(map[string]any)
		if command, present := meta["bash_command"]; present {
			text, ok := command.(string)
			if !ok || strings.TrimSpace(text) == "" || len(blocks) != 1 || block["type"] != "text" || block["text"] != text {
				return protocol.ErrInvalid
			}
			shell = true
		}
	}
	if !images && !shell && !skill {
		return nil
	}
	state := m.SessionStateOf(id)
	if state == nil {
		return protocol.ErrNotFound
	}
	driver := m.registry.Load().drivers[state.RuntimeID]
	if driver == nil || !driver.Info().Available {
		return unsupported
	}
	info := driver.Info()
	caps := info.Capabilities
	resolvedCaps := m.runtimeInfo(driver).Capabilities
	if skill && (!resolvedCaps[capri.SkillBlockInput] || !resolvedCaps[capri.CatalogSkills]) {
		return unsupported
	}
	if shell {
		if !caps[capri.Shell] {
			return unsupported
		}
		if state.Busy && !caps[capri.QueueShell] {
			return protocol.ErrBusy
		}
		return nil
	}
	if !images {
		return nil
	}
	if !caps[capri.Images] {
		return unsupported
	}
	if !modelAccess(info) && !caps[capri.ImageHandshake] {
		return nil
	}
	data, err := m.readModels(ctx, info.ID, id, true)
	if err != nil {
		return err
	}
	if data.SupportsImages != nil && !*data.SupportsImages || caps[capri.ImageHandshake] && data.SupportsImages == nil {
		return unsupported
	}
	for _, model := range data.AvailableModels {
		if model.ModelID == data.CurrentModelID && model.SupportsImages != nil && !*model.SupportsImages {
			return unsupported
		}
	}
	return nil
}
