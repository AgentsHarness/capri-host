package runtime

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type manualCompact struct {
	cancel context.CancelFunc
	end    protocol.Event
}

func (manager *Manager) CompactSession(ctx context.Context, id, instructions string) (map[string]any, error) {
	if id == "" {
		return nil, protocol.ErrInvalid
	}
	owner, err := manager.resolve(id)
	if err != nil {
		return nil, err
	}
	if info := owner.driver.Info(); !info.Available || !info.Capabilities[capri.Compact] {
		return nil, unsupported
	}
	deadline, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	if current := owner.current; current != nil {
		return current.compact(deadline, cancel, instructions)
	}
	peer, err := owner.borrow(deadline)
	if err != nil {
		return nil, err
	}
	controller, ok := peer.(protocol.Compactor)
	if !ok {
		return nil, unsupported
	}
	return controller.Compact(deadline, instructions)
}

func (current *session) compact(deadline context.Context, cancel context.CancelFunc, instructions string) (map[string]any, error) {
	// Reserve before waiting for a concurrent model read or reopening an idle
	// peer. A second write must never queue up behind the first compaction.
	job := &manualCompact{cancel: cancel}
	current.mu.Lock()
	if current.closed {
		current.mu.Unlock()
		return nil, missing
	}
	if current.manual != nil || current.switching || current.compactBusyLocked() {
		current.mu.Unlock()
		return nil, protocol.ErrBusy
	}
	current.manual = job
	current.mu.Unlock()
	if err := current.op.LockContext(deadline); err != nil {
		current.mu.Lock()
		current.manual = nil
		current.mu.Unlock()
		return nil, err
	}
	defer current.endOp()
	defer func() {
		current.mu.Lock()
		current.manual = nil
		current.mu.Unlock()
	}()
	if err := current.open(deadline); err != nil {
		return nil, err
	}
	if err := current.lockReplay(deadline); err != nil {
		return nil, err
	}
	controller, ok := current.peer.(protocol.Compactor)
	if current.peer == nil {
		current.mu.Unlock()
		return nil, errors.New("Agent 进程已退出")
	}
	if !ok {
		current.mu.Unlock()
		return nil, unsupported
	}
	if current.compactBusyLocked() {
		current.mu.Unlock()
		return nil, protocol.ErrBusy
	}
	manual := &protocol.Compaction{Reason: "manual"}
	current.compactionLocked(protocol.Event{Type: protocol.CompactStarted, Compaction: manual})
	current.mu.Unlock()
	result, err := controller.Compact(deadline, instructions)
	current.mu.Lock()
	if current.compactAt.IsZero() {
		// The attachment exited during the RPC and already published failure.
		current.mu.Unlock()
		return nil, errors.New("Agent 进程已退出")
	}
	end := job.end
	if end.Compaction != nil {
		*manual = *end.Compaction
		manual.Reason = "manual"
	}
	end.Compaction = manual
	if err != nil && deadline.Err() != nil {
		err = deadline.Err()
	}
	end.Type, err = protocol.CompactOutcome(end.Type, end.Text, err)
	if end.Type == protocol.CompactFailed {
		end.Text = err.Error()
	}
	current.compactionLocked(end)
	current.mu.Unlock()
	if err != nil && deadline.Err() != nil {
		// A cancelled stdio call can leave the agent working. Detach that peer
		// before releasing op, invalidating all subsequent callbacks.
		current.stop()
	}
	return result, err
}

func (current *session) compactBusyLocked() bool {
	return current.active != nil || len(current.pending) > 0 || len(current.queue) > 0 || current.settling || !current.compactAt.IsZero()
}

func (current *session) interruptCompactionLocked(reason string) {
	if current.compactAt.IsZero() {
		return
	}
	end := protocol.Event{Type: protocol.CompactCancelled, Compaction: &protocol.Compaction{}}
	if current.manual != nil {
		current.manual.cancel()
		end.Compaction.Reason = "manual"
		end.Type, end.Text = protocol.CompactFailed, reason
	}
	current.compactionLocked(end)
}

func (current *session) compactionLocked(event protocol.Event) {
	current.progressLocked()
	data := event.Compaction
	kind := string(event.Type)
	now := time.Now()
	update := map[string]any{"sessionUpdate": kind, "reason": data.Reason, "willRetry": data.WillRetry}
	if event.Type == protocol.CompactStarted {
		if !current.compactAt.IsZero() {
			return
		}
		if current.active == nil {
			current.beginReplay()
		}
		current.compactAt = now
		current.predictionTurn = ""
		if window := current.record.Context; window != nil && window.Size > 0 && window.Used != nil && *window.Used >= 0 {
			update["percentage"] = min(100, (*window.Used*100+window.Size/2)/window.Size)
		}
	} else {
		if !current.compactAt.IsZero() {
			update["elapsed_ms"] = now.Sub(current.compactAt).Milliseconds()
		}
		current.compactAt = time.Time{}
		if event.Text != "" {
			update["error"] = event.Text
		}
		if event.Type == protocol.CompactCompleted {
			before := data.TokensBefore
			if before <= 0 && current.record.Context != nil && current.record.Context.Used != nil && *current.record.Context.Used > 0 {
				before = *current.record.Context.Used
			}
			update["tokens_before"], update["tokens_after"] = before, data.TokensAfter
			current.record.Updated = now.UnixMilli()
			current.refreshNativeSize()
			if event.Context == nil {
				event.Context = &capri.ContextUsage{}
			}
			current.usageLocked(event)
			if current.active == nil {
				if err := current.saveLocked(); err != nil {
					log.Printf("保存压缩状态失败 %v", err)
				}
			}
		}
	}
	current.flush()
	current.appendUpdate(update, now.UnixMilli())
	current.publish(capri.Event{"type": kind, "update": update})
	if current.active == nil {
		if current.compactAt.IsZero() {
			current.endReplay()
			current.touchIdleLocked()
		}
		current.changed()
	}
}
