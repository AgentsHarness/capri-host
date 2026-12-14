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
	current, managed := manager.lookup(id)
	if managed && current == nil {
		return nil, missing
	}
	deadline, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	if !managed {
		// Open binds a borrowed peer. Closing it would close the native session.
		if !manager.native.HasSession(id) {
			return nil, missing
		}
		info := manager.native.Info()
		if !info.Available || !info.Capabilities[capri.Compact] {
			return nil, unsupported
		}
		peer, _, err := manager.native.Open(deadline, protocol.OpenOptions{ID: id, NativeID: id}, protocol.Sink{})
		if err != nil {
			return nil, err
		}
		controller, ok := peer.(protocol.Compactor)
		if !ok {
			return nil, unsupported
		}
		return controller.Compact(deadline, instructions)
	}
	return current.compact(deadline, cancel, instructions)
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
	info := current.manager.drivers[current.record.Runtime].Info()
	if !info.Available || !info.Capabilities[capri.Compact] {
		current.mu.Unlock()
		return nil, unsupported
	}
	if current.manual != nil || current.switching || current.compactBusyLocked() {
		current.mu.Unlock()
		return nil, protocol.ErrBusy
	}
	current.manual = job
	current.mu.Unlock()
	current.op.Lock()
	defer current.endOp()
	defer func() {
		current.mu.Lock()
		current.manual = nil
		current.mu.Unlock()
	}()
	if err := deadline.Err(); err != nil {
		return nil, err
	}
	if err := current.open(deadline); err != nil {
		return nil, err
	}
	current.mu.Lock()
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
	if end.Type == protocol.CompactCompleted && end.Context == nil {
		end.Context = &capri.ContextUsage{}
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
		if window := current.record.Context; window != nil && window.Size > 0 && window.Used != nil {
			update["percentage"] = *window.Used * 100 / window.Size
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
			update["tokens_before"], update["tokens_after"] = data.TokensBefore, data.TokensAfter
			current.record.Updated = now.UnixMilli()
			current.refreshNativeSize()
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
