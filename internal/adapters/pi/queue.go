package pi

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func promptCommand(prompt protocol.Prompt) (object, error) {
	var parts []string
	var images []object
	for _, block := range prompt.Blocks {
		switch block["type"] {
		case "text":
			parts = append(parts, stdio.Text(block["text"]))
		case "image":
			images = append(images, object{"type": "image", "data": block["data"], "mimeType": block["mimeType"]})
		default:
			return nil, errors.New("Pi 只支持文本与图片")
		}
	}
	command := object{"type": "prompt", "message": strings.Join(parts, "\n")}
	if len(images) > 0 {
		command["images"] = images
	}
	if prompt.Behavior != "" {
		command["streamingBehavior"] = prompt.Behavior
	}
	return command, nil
}

// Unlike prompt(streamingBehavior=steer), steer cannot start a second run
// if the previous one settles while Pi's input hooks are executing.
func (connection *peer) Steer(ctx context.Context, prompt protocol.Prompt) (bool, error) {
	return connection.enqueue(ctx, prompt, "steer")
}

func (connection *peer) BatchFollowUps() bool {
	return connection.batchMode.Load() && connection.streaming.Load() && !connection.shell.running()
}

func (connection *peer) FollowUp(ctx context.Context, prompt protocol.Prompt) (bool, error) {
	return connection.enqueue(ctx, prompt, "follow_up")
}

func (connection *peer) enqueue(ctx context.Context, prompt protocol.Prompt, method string) (bool, error) {
	if _, shell := prompt.ShellCommand(); shell || connection.shell.running() {
		return false, protocol.ErrBusy
	}
	command, err := promptCommand(prompt)
	if err != nil {
		return false, fmt.Errorf("%w: %v", protocol.ErrInvalid, err)
	}
	command["type"] = method
	delete(command, "streamingBehavior")
	reply, err := connection.Call(ctx, command)
	var rejected *stdio.Rejection
	if errors.As(err, &rejected) {
		return false, fmt.Errorf("%w: %v", protocol.ErrConflict, err)
	}
	if err != nil {
		return false, err
	}
	return reply["disposition"] != "handled", nil
}

func (connection *peer) ClearQueue(ctx context.Context) (int, error) {
	reply, err := connection.Call(ctx, object{"type": "clear_queue"})
	if err != nil {
		return 0, err
	}
	count := len(stdio.List(reply["steering"]))
	if connection.batchMode.Load() {
		count += len(stdio.List(reply["followUp"]))
	}
	return count, nil
}

// Images may be resized before delivery; never infer them from queue text.
func deliveredBlocks(message object) []capri.ContentBlock {
	if text, ok := message["content"].(string); ok {
		return []capri.ContentBlock{{"type": "text", "text": text}}
	}
	var blocks []capri.ContentBlock
	for _, part := range stdio.List(message["content"]) {
		b := stdio.Map(part)
		switch b["type"] {
		case "text":
			blocks = append(blocks, capri.ContentBlock{"type": "text", "text": b["text"]})
		case "image":
			blocks = append(blocks, capri.ContentBlock{"type": "image", "data": b["data"], "mimeType": b["mimeType"]})
		}
	}
	return blocks
}
