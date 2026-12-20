package rpc

import (
	"context"
	"fmt"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func codexReviewTarget(prompt protocol.Prompt) (object, error) {
	if len(prompt.Blocks) != 1 || prompt.Blocks[0]["type"] != "text" {
		return nil, nil
	}
	line := stdio.Text(prompt.Blocks[0]["text"])
	if !strings.HasPrefix(line, "/review") {
		return nil, nil
	}
	fields := strings.Fields(line)
	if fields[0] != "/review" {
		return nil, nil
	}
	instructions := strings.TrimSpace(line[len("/review"):])
	if instructions == "" || instructions == "--uncommitted" {
		return object{"type": "uncommittedChanges"}, nil
	}
	if !strings.HasPrefix(instructions, "--") {
		return object{"type": "custom", "instructions": instructions}, nil
	}
	flag, value, assigned := strings.Cut(fields[1], "=")
	if !assigned && len(fields) == 3 {
		value = fields[2]
	}
	if value != "" && !strings.HasPrefix(value, "-") && (!assigned || len(fields) == 2) {
		switch flag {
		case "--base":
			return object{"type": "baseBranch", "branch": value}, nil
		case "--commit":
			return object{"type": "commit", "sha": value}, nil
		}
	}
	return nil, fmt.Errorf("%w：/review 支持 --base <分支>、--commit <提交> 或自定义审查指令", protocol.ErrInvalid)
}

func (connection *peer) startCodexReview(ctx context.Context, prompt protocol.Prompt) (bool, error) {
	target, err := codexReviewTarget(prompt)
	if err != nil || target == nil {
		return err != nil, err
	}
	// review/start only accepts a target. Apply the same native settings
	// as turn/start before dispatch so a new selection takes effect here.
	settings, err := connection.codexTurnSettings()
	if err != nil {
		return true, err
	}
	if _, err := call(connection.client, ctx, "thread/settings/update", settings); err != nil {
		return true, err
	}
	connection.mu.Lock()
	connection.codex.reviewStarting = true
	connection.mu.Unlock()
	result, err := call(connection.client, ctx, "review/start", object{
		"threadId": connection.id, "delivery": "inline", "target": target,
	})
	turn := stdio.Text(stdio.Map(result["turn"])["id"])
	connection.mu.Lock()
	defer connection.mu.Unlock()
	if err != nil || turn == "" || result["reviewThreadId"] != connection.id {
		connection.codex.reviewStarting = false
		if err == nil {
			err = protocol.ErrConflict
		}
		return true, err
	}
	if connection.turn == "" && turn != connection.codex.completedTurn {
		connection.turn = turn
	}
	connection.trackCodexRead(turn)
	return true, nil
}

// Inline review starts a nested turn. turn/interrupt needs its child ID,
// while turn/completed reports the root ID returned by review/start.
func (connection *peer) codexReviewTurnStarted(turn object) {
	id := stdio.Text(turn["id"])
	connection.mu.Lock()
	if connection.codex.reviewStarting {
		connection.codex.reviewStarting = false
		connection.codex.reviewRoot = stdio.Text(turn["rootTurnId"])
	}
	connection.mu.Unlock()
	connection.codexTurnStarted(id)
}

func (connection *peer) codexReviewTurnCompleted(turn object) {
	id := stdio.Text(turn["id"])
	connection.mu.Lock()
	if root := connection.codex.reviewRoot; root != "" && (id == root || id == connection.turn) {
		connection.turn = id
		connection.codex.reviewRoot = ""
	}
	connection.mu.Unlock()
	connection.codexTurnCompleted(turn)
}

// A bad base branch fails after review/start has acknowledged scheduling.
// Codex emits no turn/started or turn/completed for that rejected target.
func (connection *peer) codexReviewError(params object) {
	id := stdio.Text(params["turnId"])
	if id == "" || params["willRetry"] != false {
		return
	}
	connection.mu.Lock()
	if !connection.codex.reviewStarting || connection.turn != "" && connection.turn != id {
		connection.mu.Unlock()
		return
	}
	connection.codex.reviewStarting = false
	connection.mu.Unlock()
	connection.codexTurnCompleted(object{"id": id, "status": "failed", "error": params["error"]})
}

func (connection *peer) codexReviewExited(item object) {
	if review := stdio.Text(item["review"]); review != "" {
		connection.sink.Emit(protocol.Event{Type: protocol.Text, Text: review})
	}
}
