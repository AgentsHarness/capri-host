package runtime

import (
	"context"
	"fmt"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

const stallInterval = 5 * time.Minute

// Guarded by session.mu. Only a live turn owns a timer. Native heartbeats,
// status reads and accounting updates do not advance the progress clock.
type stallWatch struct {
	last     time.Time
	timer    *time.Timer
	tools    map[string]bool
	id       string
	recovery chan error
}

func (current *session) observeToolLocked(event protocol.Event) {
	tool := event.Tool
	if tool.ID != "" {
		switch tool.Status {
		case "completed", "failed", "cancelled", "canceled":
			delete(current.stall.tools, tool.ID)
		case "pending", "in_progress", "running", "":
			if tool.Status == "" && event.Type == protocol.ToolUpdate {
				break
			}
			if current.stall.tools == nil {
				current.stall.tools = make(map[string]bool)
			}
			current.stall.tools[tool.ID] = true
		}
	}
	current.progressLocked()
}

func (current *session) progressLocked() {
	if current.active == nil || current.cancelSettled {
		return
	}
	watch := &current.stall
	watch.last = time.Now()
	current.setStallLocked("")
	if watch.timer == nil && watch.recovery == nil {
		target := current.active
		watch.timer = time.AfterFunc(stallInterval, func() {
			current.mu.Lock()
			defer current.mu.Unlock()
			if current.active == target && current.stall.timer != nil {
				current.checkStallLocked()
			}
		})
	}
}

func (current *session) canStallLocked() bool {
	return current.active != nil && current.peer != nil && !current.closed &&
		(current.hosted || len(current.queue) == 0) &&
		!current.cancelSettled && !current.settling && current.compactAt.IsZero() &&
		len(current.pending) == 0 && current.replying == 0 && len(current.stall.tools) == 0 &&
		len(current.census.running) == 0 && len(current.runningChildren) == 0
}

func (current *session) checkStallLocked() {
	watch := &current.stall
	// Recalculate only at expiry instead of resetting a timer on every token.
	if remaining := stallInterval - time.Since(watch.last); remaining > 0 {
		watch.timer.Reset(remaining)
		return
	}
	watch.timer = nil
	if current.canStallLocked() && watch.id == "" && watch.recovery == nil {
		current.setStallLocked(uniqueID("stall"))
	}
}

func (current *session) setStallLocked(id string) {
	if current.stall.id == id {
		return
	}
	current.stall.id = id
	// Global roster patches also reach clients viewing a different session.
	row := map[string]any{"sessionId": current.record.ID, "runtimeId": current.record.Runtime, "stallId": id}
	current.manager.bus.Publish(capri.Event{"type": "sessions_changed", "params": map[string]any{"upserted": []any{row}}})
}

func (current *session) endWatchLocked() {
	if current.stall.timer != nil {
		current.stall.timer.Stop()
	}
	if done := current.stall.recovery; done != nil {
		done <- protocol.ErrConflict
	}
	current.setStallLocked("")
	current.stall = stallWatch{}
}

// RecoverStall consumes exactly one alert. Wait for a native cancellation,
// not just the interrupt RPC acknowledgement. Queue settlement also takes op.
func (manager *Manager) RecoverStall(ctx context.Context, request capri.RecoverStallRequest) error {
	current, ok := manager.lookup(request.SessionID)
	if !ok {
		return protocol.ErrNotFound
	}
	wait, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := current.op.LockContext(wait); err != nil {
		return err
	}
	current.mu.Lock()
	if request.StallID == "" || current.stall.id != request.StallID || !current.canStallLocked() {
		current.mu.Unlock()
		current.endOp()
		return protocol.ErrConflict
	}
	peer := current.peer
	done := make(chan error, 1)
	current.stall.recovery = done
	current.setStallLocked("")
	current.mu.Unlock()
	err := cancelTurn(wait, peer, map[string]any{"cancelSubagents": false})
	if err != nil {
		current.abortRecovery(done)
		current.endOp()
		return fmt.Errorf("中断失败：%w", err)
	}
	current.endOp()
	select {
	case err := <-done:
		return err
	case <-wait.Done():
		if current.abortRecovery(done) {
			return fmt.Errorf("未确认中断，请检查会话状态：%w", wait.Err())
		}
		// The handoff is already committed. submit has its own deadline.
		return <-done
	}
}

func (current *session) abortRecovery(done chan error) bool {
	current.mu.Lock()
	defer current.mu.Unlock()
	if current.stall.recovery != done {
		return false
	}
	current.stall.recovery = nil
	current.progressLocked()
	return true
}

// Like a queued prompt, hand off under op and mu before another writer or
// an idle archive refresh can intervene. Release mu before starting the RPC.
func (current *session) continueInterrupted() {
	done := current.stall.recovery
	current.stall.recovery = nil
	prompt := protocol.Prompt{
		ID:              uniqueID("turn"),
		Blocks:          []capri.ContentBlock{{"type": "text", "text": "继续"}},
		QuestionTimeout: current.active.QuestionTimeout,
	}
	current.completeTurn(protocol.Event{Type: protocol.Cancelled})
	current.seen[prompt.ID] = true
	peer := current.peer
	current.begin(prompt)
	current.mu.Unlock()
	done <- current.submit(context.Background(), peer, prompt)
}
