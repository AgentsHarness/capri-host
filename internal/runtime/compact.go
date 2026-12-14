package runtime

import (
	"context"
	"log"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (manager *Manager) CompactSession(ctx context.Context, id, instructions string) (map[string]any, error) {
	current, err := manager.controlSession(id)
	if err != nil {
		return nil, err
	}
	// Directory/model reads can be in flight while a user submits /compact.
	// Reject an actual running turn, then recheck after the read releases op.
	if state, _, _ := current.snapshot(); state.Busy || state.AwaitingInput {
		return nil, protocol.ErrBusy
	}
	current.op.Lock()
	defer current.endOp()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	state, _, _ := current.snapshot()
	if !manager.drivers[state.RuntimeID].Info().Capabilities["compact"] {
		return nil, unsupported
	}
	// Pi's manual compact aborts any running turn before starting.
	if state.Busy || state.AwaitingInput {
		return nil, protocol.ErrBusy
	}
	deadline, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	if err := current.open(deadline); err != nil {
		return nil, err
	}
	current.mu.Lock()
	controller, ok := current.peer.(protocol.Compactor)
	if !ok {
		current.mu.Unlock()
		return nil, unsupported
	}
	if !current.compactAt.IsZero() || len(current.pending) > 0 {
		current.mu.Unlock()
		return nil, protocol.ErrBusy
	}
	manual := &protocol.Compaction{Reason: "manual"}
	current.compactionLocked(protocol.Event{Type: protocol.CompactStarted, Compaction: manual})
	current.mu.Unlock()
	result, err := controller.Compact(deadline, instructions)
	if err != nil && deadline.Err() != nil {
		// The synchronous command may still be running after the caller disconnects.
		current.stop()
		return nil, err
	}
	var metrics protocol.Metrics
	if reader, ok := controller.(protocol.LiveStats); ok && err == nil {
		// The stdout reader must stay available to deliver the stats response.
		probe, stop := context.WithTimeout(deadline, 3*time.Second)
		if reader.RefreshStats(probe, &metrics) != nil {
			metrics.Stats.Context = nil
		}
		stop()
	}
	current.mu.Lock()
	defer current.mu.Unlock()
	// A native end event normally precedes the reply. Handle RPC-only peers too.
	if !current.compactAt.IsZero() {
		end := protocol.Event{Type: protocol.CompactCompleted, Compaction: manual, Context: &capri.ContextUsage{}}
		if err != nil {
			end.Type, end.Text = protocol.CompactFailed, err.Error()
		}
		current.compactionLocked(end)
	}
	if window := metrics.Stats.Context; window != nil && (window.Used != nil || current.record.Context == nil || window.Size != current.record.Context.Size) {
		current.usageLocked(protocol.Event{Type: protocol.Usage, Context: window})
		if err := current.saveLocked(); err != nil {
			return nil, err
		}
	}
	return result, err
}

func (current *session) interruptCompactionLocked() {
	if !current.compactAt.IsZero() {
		current.compactionLocked(protocol.Event{Type: protocol.CompactCancelled, Compaction: &protocol.Compaction{}})
	}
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
