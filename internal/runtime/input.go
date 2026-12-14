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
	images, shell := false, false
	for _, block := range blocks {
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
	if !images && !shell {
		return nil
	}
	if id == "" && m.native != nil {
		id = m.native.Snapshot().SessionID
	}
	state := m.SessionStateOf(id)
	if state == nil {
		return protocol.ErrNotFound
	}
	driver := m.drivers[state.RuntimeID]
	if driver == nil || !driver.Info().Available {
		return unsupported
	}
	info := driver.Info()
	caps := info.Capabilities
	if shell {
		if !caps[capri.Shell] {
			return unsupported
		}
		if state.Busy && !caps[capri.QueueShell] {
			return protocol.ErrBusy
		}
		return nil
	}
	if !caps[capri.Images] {
		return unsupported
	}
	if !modelAccess(info) && !caps[capri.ImageHandshake] {
		return nil
	}
	data, err := m.RuntimeModels(ctx, info.ID, id)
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

func allowNativeSeeds(caps map[string]bool, seeds ...map[string]any) bool {
	for _, seed := range seeds {
		for key := range seed {
			switch key {
			case "autoMode", "auto_mode", "yoloMode", "yolo_mode", "permissionMode", "permission_mode", "planMode", "plan_mode":
				if !capri.NativeExtensionAllowed(caps, capri.GrokMode) {
					return false
				}
			case "mcpServers", "mcp_servers":
				if !capri.NativeExtensionAllowed(caps, capri.GrokMcpManage) {
					return false
				}
			}
		}
	}
	return true
}
