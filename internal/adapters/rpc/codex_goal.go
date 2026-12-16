package rpc

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func isCodexGoal(line string) bool {
	args, ok := strings.CutPrefix(line, "/goal")
	first, _ := utf8.DecodeRuneInString(args)
	return ok && (args == "" || unicode.IsSpace(first))
}

type codexThreadGoal struct {
	ThreadID, Objective, Status string
	TokenBudget                 *int64
	TokensUsed                  int64
}

func (g *codexThreadGoal) describe() string {
	if g == nil {
		return "当前会话未设置目标"
	}
	state := map[string]string{"active": "执行中", "paused": "已暂停", "complete": "已完成", "blocked": "受阻", "usageLimited": "已达用量上限", "budgetLimited": "已达预算上限"}[g.Status]
	if state == "" {
		state = g.Status
	}
	text := fmt.Sprintf("目标（%s）%s", state, g.Objective)
	if g.TokenBudget != nil {
		text += fmt.Sprintf("\n已使用 %d / %d tokens", g.TokensUsed, *g.TokenBudget)
	}
	return text
}

func (connection *peer) readCodexGoal(ctx context.Context) (*codexThreadGoal, error) {
	result, err := call(connection.client, ctx, "thread/goal/get", object{"threadId": connection.id})
	if err != nil {
		return nil, err
	}
	return decodeCodexGoal(result, connection.id)
}

func decodeCodexGoal(result object, id string) (*codexThreadGoal, error) {
	raw, ok := result["goal"]
	if !ok || id == "" {
		return nil, protocol.ErrConflict
	}
	if raw == nil {
		return nil, nil
	}
	var goal codexThreadGoal
	if decodeResult(stdio.Map(raw), &goal) != nil || goal.ThreadID != id || strings.TrimSpace(goal.Objective) == "" || goal.Status == "" {
		return nil, protocol.ErrConflict
	}
	return &goal, nil
}

// An active goal schedules its own turns. Install the observer before set,
// since the notification stream can overtake the scheduling reply.
func (connection *peer) codexGoal(ctx context.Context, line string) (string, bool, error) {
	if connection.driver.Kind != "codex" || !isCodexGoal(line) {
		return "", false, protocol.ErrInvalid
	}
	owner, err := connection.driver.branchPeer(protocol.HistorySource{ID: connection.publicID, NativeID: connection.id, Cwd: connection.cwd})
	if err != nil || owner != connection {
		return "", false, protocol.ErrConflict
	}
	thread, err := connection.codexBranchThread(ctx)
	if err != nil {
		return "", false, err
	}
	current, err := connection.readCodexGoal(ctx)
	if err != nil {
		return "", false, err
	}
	args := strings.TrimSpace(strings.TrimPrefix(line, "/goal"))
	switch args {
	case "", "status":
		return current.describe(), false, nil
	case "clear":
		result, err := call(connection.client, ctx, "thread/goal/clear", object{"threadId": connection.id, "origin": "user"})
		if err != nil {
			return "", false, err
		}
		after, err := connection.readCodexGoal(ctx)
		if err != nil {
			return "", false, err
		}
		if after != nil || result["cleared"] != (current != nil) {
			return "", false, protocol.ErrConflict
		}
		if current == nil {
			return current.describe(), false, nil
		}
		return "已清除当前会话目标", false, nil
	case "pause", "resume":
		if current == nil {
			return current.describe(), false, nil
		}
		if args == "pause" {
			if current.Status != "active" {
				return current.describe(), false, nil
			}
			paused, err := connection.setCodexGoal(ctx, object{"status": "paused", "origin": "user"}, current.Objective)
			return paused.describe(), false, err
		}
	}
	if stdio.Map(thread["status"])["type"] == "active" {
		return "", false, protocol.ErrBusy
	}
	settings, err := connection.codexTurnSettings()
	if err != nil {
		return "", false, err
	}
	if _, err = call(connection.client, ctx, "thread/settings/update", settings); err != nil {
		return "", false, err
	}
	params := object{"status": "active", "origin": "user"}
	objective := args
	if args == "resume" {
		objective = current.Objective
	} else {
		params["objective"] = objective
	}
	runCtx, cancel := context.WithCancel(context.Background())
	run := &codexGoalRun{objective: objective, wake: make(chan struct{}, 1), cancel: cancel, done: make(chan struct{})}
	connection.mu.Lock()
	if connection.turn != "" || connection.codex.goal != nil || connection.codex.compact != nil {
		connection.mu.Unlock()
		cancel()
		return "", false, protocol.ErrBusy
	}
	connection.codex.goal = run
	connection.mu.Unlock()
	active, err := connection.setCodexGoal(ctx, params, objective)
	if err != nil {
		cancel()
		var rejection *stdio.Rejection
		if !errors.As(err, &rejection) {
			err = errors.Join(err, connection.stopCodexGoal(run))
		}
		connection.mu.Lock()
		connection.codex.goal = nil
		connection.mu.Unlock()
		close(run.done)
		return "", false, err
	}
	go connection.watchCodexGoal(runCtx, run)
	return active.describe() + "\n\n", true, nil
}

func (connection *peer) setCodexGoal(ctx context.Context, params object, objective string) (*codexThreadGoal, error) {
	params["threadId"] = connection.id
	result, err := call(connection.client, ctx, "thread/goal/set", params)
	if err != nil {
		return nil, err
	}
	ack, err := decodeCodexGoal(result, connection.id)
	if err != nil || ack == nil || ack.Objective != objective || ack.Status != params["status"] {
		return nil, protocol.ErrConflict
	}
	goal, err := connection.readCodexGoal(ctx)
	if err != nil {
		return nil, fmt.Errorf("Codex 未确认目标状态：%v", err)
	}
	if goal == nil || goal.Objective != objective || goal.Status != ack.Status && ack.Status != "active" {
		return nil, protocol.ErrConflict
	}
	return goal, nil
}

// One Host prompt covers all of Codex's automatic continuation turns. The
// stdout reader only signals state changes. It must never wait for its own RPC.
type codexGoalRun struct {
	objective string
	wake      chan struct{}
	cancel    context.CancelFunc
	done      chan struct{}
	err       error          // available after done
	last      protocol.Event // protected by peer.mu
}

func (run *codexGoalRun) signal() {
	select {
	case run.wake <- struct{}{}:
	default:
	}
}

func (connection *peer) watchCodexGoal(ctx context.Context, run *codexGoalRun) {
	defer run.cancel()
	defer close(run.done)
	event := connection.waitCodexGoal(ctx, run)
	if event.Type != protocol.Done {
		run.err = connection.stopCodexGoal(run)
		if run.err != nil {
			event = protocol.Event{Type: protocol.Failed, Text: run.err.Error()}
		}
	}
	connection.mu.Lock()
	connection.codex.goal = nil
	connection.mu.Unlock()
	connection.sink.Emit(event)
}

func (connection *peer) waitCodexGoal(ctx context.Context, run *codexGoalRun) protocol.Event {
	for {
		connection.mu.Lock()
		running, last := connection.turn != "", run.last
		connection.mu.Unlock()
		if ctx.Err() != nil {
			return protocol.Event{Type: protocol.Cancelled}
		}
		if last.Type == protocol.Failed || last.Type == protocol.Cancelled {
			return last
		}
		var timeout <-chan time.Time
		if !running {
			// Limit only the gap between automatic turns, never an active
			// model request or a prompt awaiting approval.
			timeout = time.After(5 * time.Second)
			if last.Type == protocol.Done {
				readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
				goal, err := connection.readCodexGoal(readCtx)
				cancel()
				if ctx.Err() != nil {
					return protocol.Event{Type: protocol.Cancelled}
				}
				if err != nil {
					return protocol.Event{Type: protocol.Failed, Text: err.Error()}
				}
				if goal == nil || goal.Status != "active" || goal.Objective != run.objective {
					connection.mu.Lock()
					idle := connection.turn == ""
					connection.mu.Unlock()
					if idle {
						return last
					}
				}
			}
		}
		select {
		case <-run.wake:
		case <-ctx.Done():
			return protocol.Event{Type: protocol.Cancelled}
		case <-connection.Done():
			return protocol.Event{Type: protocol.Failed, Text: "Codex 已退出"}
		case <-timeout:
			return protocol.Event{Type: protocol.Failed, Text: "Codex 未启动下一轮目标执行"}
		}
	}
}

func (connection *peer) cancelCodexGoal(ctx context.Context) (bool, error) {
	connection.mu.Lock()
	run := connection.codex.goal
	connection.mu.Unlock()
	if run == nil {
		return false, nil
	}
	run.cancel()
	select {
	case <-run.done:
		return true, run.err
	case <-ctx.Done():
		return true, ctx.Err()
	}
}

// Interrupt alone leaves a native goal active. Disarm it first and interrupt
// only this thread's current turn, including one started during the pause.
func (connection *peer) stopCodexGoal(run *codexGoalRun) error {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	goal, err := connection.readCodexGoal(ctx)
	if err == nil && goal != nil && goal.Status == "active" && goal.Objective == run.objective {
		_, err = connection.setCodexGoal(ctx, object{"origin": "automatic", "status": "paused"}, run.objective)
	}
	connection.mu.Lock()
	turn := connection.turn
	connection.mu.Unlock()
	if turn == "" {
		return err
	}
	_, interrupted := call(connection.client, ctx, "turn/interrupt", object{"threadId": connection.id, "turnId": turn})
	// The reply can arrive before the turn/completed notification. Keep the
	// old observer attached until that notification has been consumed.
	for {
		connection.mu.Lock()
		idle := connection.turn == ""
		connection.mu.Unlock()
		if idle {
			return err
		}
		if interrupted != nil {
			return errors.Join(err, interrupted)
		}
		select {
		case <-run.wake:
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		}
	}
}
