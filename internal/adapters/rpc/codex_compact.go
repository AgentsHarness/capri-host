package rpc

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// thread/compact/start acknowledges scheduling only. Its turn ID and the
// actual outcome arrive on the notification stream, sometimes before the RPC
// goroutine receives the scheduling acknowledgement.
type codexCompaction struct {
	started   chan string
	done      chan protocol.Event
	turn      string
	confirmed bool
	before    int64
	usage     *protocol.UsageDelta
	window    *capri.ContextUsage
}

func (connection *peer) compactCodex(ctx context.Context, instructions string) (object, error) {
	if strings.TrimSpace(instructions) != "" {
		return nil, errors.New("Codex 的 /compact 不接受额外指令")
	}
	job := &codexCompaction{started: make(chan string, 1), done: make(chan protocol.Event, 1)}
	connection.mu.Lock()
	if connection.turn != "" || connection.codex.compact != nil || connection.codex.goal != nil {
		connection.mu.Unlock()
		return nil, protocol.ErrBusy
	}
	connection.codex.compact = job
	if window := connection.codex.window; window != nil && window.Used != nil {
		job.before = *window.Used
	}
	connection.mu.Unlock()
	defer func() {
		connection.mu.Lock()
		connection.codex.compact = nil
		connection.mu.Unlock()
	}()

	result, err := call(connection.client, ctx, "thread/compact/start", object{"threadId": connection.id})
	if err != nil && ctx.Err() == nil {
		return nil, err
	}
	select {
	case event := <-job.done:
		connection.sink.Emit(event)
		_, err := protocol.CompactOutcome(event.Type, event.Text, nil)
		return result, err
	case <-ctx.Done():
		// Interrupt just this job, even if cancellation raced turn/started.
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		select {
		case turn := <-job.started:
			_, _ = call(connection.client, stop, "turn/interrupt", object{"threadId": connection.id, "turnId": turn})
		case <-job.done:
		case <-connection.Done():
		case <-stop.Done():
		}
		return nil, ctx.Err()
	case <-connection.Done():
		return nil, errors.New("Codex 在压缩过程中退出")
	}
}

func (connection *peer) codexTurnStarted(turn string) {
	if turn == "" {
		return
	}
	connection.mu.Lock()
	defer connection.mu.Unlock()
	connection.turn = turn
	if cancel := connection.codex.cancelSample; cancel != nil {
		cancel()
		connection.codex.cancelSample = nil
	}
	connection.codex.predictionTurn = ""
	connection.codex.predictionText = ""
	connection.codex.planItem = ""
	connection.codex.readRevision = ""
	if goal := connection.codex.goal; goal != nil {
		goal.signal()
	}
	if job := connection.codex.compact; job != nil && job.turn == "" {
		job.turn = turn
		job.started <- turn
	}
}

func (connection *peer) codexCompactionItem(method, turn string) {
	connection.mu.Lock()
	state := &connection.codex
	if turn == "" || turn != connection.turn {
		connection.mu.Unlock()
		return
	}
	if job := state.compact; job != nil {
		if job.turn == turn && method == "item/completed" {
			job.confirmed = true
		}
		connection.mu.Unlock()
		return
	}
	var event protocol.Event
	switch {
	case method == "item/started" && state.autoCompact == nil:
		data := &protocol.Compaction{Reason: "auto"}
		if state.window != nil && state.window.Used != nil {
			data.TokensBefore = *state.window.Used
		}
		state.autoCompact = data
		event = protocol.Event{Type: protocol.CompactStarted, Compaction: data}
	case method == "item/completed" && state.autoCompact != nil:
		data := *state.autoCompact
		if state.window != nil && state.window.Used != nil {
			data.TokensAfter = *state.window.Used
		}
		state.autoCompact = nil
		event = protocol.Event{Type: protocol.CompactCompleted, Compaction: &data, Context: state.window}
	}
	connection.mu.Unlock()
	if event.Compaction != nil {
		connection.sink.Emit(event)
	}
}

func (connection *peer) codexTurnCompleted(turn object) {
	id := stdio.Text(turn["id"])
	connection.mu.Lock()
	if id != "" && (connection.turn != "" && connection.turn != id || connection.codex.completedTurn == id) {
		connection.mu.Unlock()
		return
	}
	connection.turn = ""
	connection.codex.completedTurn = id
	event := protocol.Event{Type: protocol.Done}
	switch turn["status"] {
	case "interrupted":
		event.Type = protocol.Cancelled
	case "failed":
		event.Type = protocol.Failed
		event.Text = stdio.Text(stdio.Map(turn["error"])["message"])
		if event.Text == "" {
			event.Text = "Codex 执行失败"
		}
	}
	if job := connection.codex.compact; job != nil {
		if job.turn == id && id != "" {
			event.Compaction = &protocol.Compaction{Reason: "manual", TokensBefore: job.before}
			switch {
			case event.Type == protocol.Cancelled:
				event.Type = protocol.CompactCancelled
			case event.Type == protocol.Failed:
				event.Type = protocol.CompactFailed
			case turn["status"] != "completed" || !job.confirmed:
				event.Type, event.Text = protocol.CompactFailed, "Codex 未确认上下文压缩完成"
			default:
				event.Type, event.Context, event.Usage = protocol.CompactCompleted, job.window, job.usage
				if job.window != nil && job.window.Used != nil {
					event.Compaction.TokensAfter = *job.window.Used
				}
			}
			job.done <- event
		}
		connection.mu.Unlock()
		return
	}
	goal := connection.codex.goal
	if id != "" && (goal != nil || connection.codex.readTurn == id) {
		connection.markCodexTurnRead()
	}
	auto := connection.codex.autoCompact
	connection.codex.autoCompact = nil
	if turn["status"] == "completed" && goal == nil && auto == nil && connection.codex.canPredict() {
		event.PredictionTurnID = id
	}
	connection.mu.Unlock()
	// A failed or interrupted turn can end without item/completed. Settle
	// its automatic compression before the Host hands off to a follow-up.
	if auto != nil {
		end := protocol.Event{Type: protocol.CompactFailed, Compaction: auto, Text: event.Text}
		if event.Type == protocol.Cancelled {
			end.Type = protocol.CompactCancelled
		} else if end.Text == "" {
			end.Text = "Codex 未确认上下文压缩完成"
		}
		connection.sink.Emit(end)
	}
	if goal != nil {
		connection.mu.Lock()
		goal.last = event
		goal.signal()
		connection.mu.Unlock()
		return
	}
	connection.sink.Emit(event)
}
