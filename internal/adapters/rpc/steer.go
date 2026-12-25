package rpc

import (
	"context"
	"errors"
	"fmt"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Only an explicit native rejection is safe to restore to the Host queue.
// A transport failure could have happened after the input was delivered.
func (connection *peer) Steer(ctx context.Context, prompt protocol.Prompt) (bool, error) {
	if connection.driver.Kind == "codex" {
		return false, connection.steerCodex(ctx, prompt)
	}
	for _, block := range prompt.Blocks {
		if block["type"] != "text" && (block["type"] != "image" || !connection.images) {
			return false, protocol.ErrInvalid
		}
	}
	if connection.driver.Kind == "agy" {
		return false, connection.steerAGY(ctx, prompt)
	}
	reply, err := call(connection.client, ctx, "_capri/steer", object{"sessionId": connection.id, "prompt": prompt.Blocks})
	if err != nil {
		return false, steerError(err)
	}
	if reply["queued"] != true {
		return false, errors.New("DSH 未确认引导消息")
	}
	return true, nil
}

func steerError(err error) error {
	var rejected *stdio.Rejection
	if errors.As(err, &rejected) {
		return fmt.Errorf("%w: %v", protocol.ErrConflict, err)
	}
	return err
}

func (connection *peer) ClearQueue(ctx context.Context) (int, error) {
	if connection.driver.Kind != "dsh" {
		// turn/steer transfers ownership immediately. Only the Host's
		// follow-up queue remains editable.
		return 0, nil
	}
	reply, err := call(connection.client, ctx, "_capri/clearQueue", object{"sessionId": connection.id})
	if err != nil {
		return 0, err
	}
	removed, ok := reply["removed"].(float64)
	if !ok || removed < 0 || float64(int(removed)) != removed {
		return 0, protocol.ErrConflict
	}
	return int(removed), nil
}

func (connection *peer) harnessSteered(params object) {
	var event struct{ Blocks []capri.ContentBlock }
	if decodeResult(params, &event) == nil && len(event.Blocks) != 0 {
		connection.sink.Emit(protocol.Event{Type: protocol.Dequeue, Steered: event.Blocks})
	}
}
