package acp

import (
	"context"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Queue edits are ACP notifications. Only queue_changed confirms the result.
func (b *Bridge) ControlQueue(ctx context.Context, id string, command protocol.QueueCommand) error {
	if id == "" {
		return protocol.ErrInvalid
	}
	params := map[string]any{kSessionID: id}
	switch command.Action {
	case "clear":
	case "reorder":
		params["orderedIds"] = command.IDs
	case "edit", "remove", "interject":
		params["id"] = command.ID
		if command.CheckVersion || command.ExpectedVersion != 0 {
			params["expectedVersion"] = command.ExpectedVersion
		}
		if command.Action != "remove" && command.NewText != "" {
			params["newText"] = command.NewText
		}
	case "hold_edit", "release_edit":
		params["id"] = command.ID
	default:
		return protocol.ErrUnsupported
	}
	_, err := b.XaiNotify(ctx, "x.ai/queue/"+command.Action, params)
	return err
}

func (b *Bridge) Interject(ctx context.Context, req capri.QueueRequest, text string) (any, error) {
	if req.SessionID == "" {
		return nil, protocol.ErrInvalid
	}
	return b.XaiCall(ctx, "x.ai/interject", map[string]any{kSessionID: req.SessionID, "text": text})
}
