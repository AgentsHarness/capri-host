package acp

import (
	"context"
	"errors"
	"maps"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-hub/wire/session"
)

// A manual RPC can emit a completion without a start, or only reply. Keep
// the native details until the reply so both cases publish precisely once.
type manualCompact struct {
	started time.Time
	used    *int64
	end     protocol.Kind
	update  map[string]any
}

func (b *Bridge) captureCompact(id, kind string, update map[string]any) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.sessions[id]
	if s == nil {
		return false
	}
	if kind == "usage_update" {
		if s.compact == nil || s.compact.started.IsZero() {
			return false
		}
		if used, ok := asInt(update[kUsed]); ok {
			s.compact.used = &used
		}
		if size := toInt64(update[kSize]); size > 0 {
			s.usageSize = size
		}
		return true
	}
	if s.compact == nil {
		// A second carrier can deliver the same end after the reply. A new
		// automatic run starts its own lifecycle, including during a turn.
		if protocol.Kind(kind) == protocol.CompactStarted {
			s.compactEnded = false
		}
		return s.compactEnded && !s.Busy
	}
	if protocol.Kind(kind) != protocol.CompactStarted && s.compact.end == "" {
		s.compact.end = protocol.Kind(kind)
		s.compact.update = maps.Clone(update)
	}
	return true
}

func (b *Bridge) publishCompact(id string, kind protocol.Kind, update map[string]any) {
	update[kSessionUpdate], update["reason"] = string(kind), "manual"
	b.Broadcast(Event{kType: string(kind), kSessionID: id, kUpdate: update})
}

func (b *Bridge) CompactSession(ctx context.Context, id, instructions string) (map[string]any, error) {
	if err := b.pinProcess(ctx); err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	b.mu.Lock()
	s := b.sessions[id]
	if s == nil {
		b.mu.Unlock()
		return nil, protocol.ErrNotFound
	}
	if s.Busy || s.AwaitingInput || s.compact != nil || s.switchingModel || s.historyWrite || s.closing || queueHoldsWork(b.queueSnapshots[id]) {
		b.mu.Unlock()
		return nil, protocol.ErrBusy
	}
	job := &manualCompact{update: map[string]any{}}
	s.compact = job
	if s.unloaded {
		b.mu.Unlock()
		// Idle eviction keeps the roster row. Restore that same actor before use.
		err := b.ensureResident(ctx, id)
		b.mu.Lock()
		if b.sessions[id] != s {
			b.mu.Unlock()
			return nil, protocol.ErrNotFound
		}
		if err != nil {
			s.compact = nil
			b.syncBusyLocked(s)
			b.mu.Unlock()
			return nil, err
		}
	}
	job.started = time.Now()
	b.syncBusyLocked(s)
	b.publishCompact(id, protocol.CompactStarted, map[string]any{})
	b.broadcastRosterChange()
	b.mu.Unlock()
	params := map[string]any{kSessionID: id}
	if instructions != "" {
		params["userContext"] = instructions
	}
	result, err := b.request(ctx, "_x.ai/compact_conversation", params, 5*time.Minute)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.sessions[id] != s {
		// Process reset already ended the operation on the old attachment.
		if err == nil {
			err = errors.New("Agent 进程已退出")
		}
		return nil, err
	}
	s.compact = nil
	s.compactEnded = true
	b.syncBusyLocked(s)
	var rpc *RPCError
	if errors.As(err, &rpc) && rpc.Kind == "compact_cancelled" {
		job.end = protocol.CompactCancelled
	}
	message, _ := job.update["error"].(string)
	kind, err := protocol.CompactOutcome(job.end, message, err)
	switch kind {
	case protocol.CompactFailed:
		job.update["error"] = err.Error()
	case protocol.CompactCompleted:
		if used, ok := asInt(pick([]map[string]any{job.update}, "tokens_after", "tokensAfter")); ok {
			job.used = &used
		}
		s.usageUsed = 0
		if job.used != nil {
			s.usageUsed = *job.used
		}
		b.usageLastUsed[id] = s.usageUsed
		usage := session.UsageEvent(nil)
		usage[kSessionID], usage[kUsed] = id, job.used
		if s.usageSize > 0 {
			usage[kSize] = s.usageSize
		}
		b.Broadcast(usage)
	}
	job.update["elapsed_ms"] = time.Since(job.started).Milliseconds()
	b.publishCompact(id, kind, job.update)
	b.broadcastRosterChange()
	return result, err
}

// Close, deletion and idle eviction all release the native actor. Reserve it
// under the same lock as compaction before sending an asynchronous RPC.
func (b *Bridge) reserveClose(id string) (func(), error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.reserveCloseLocked(id, false)
}

func (b *Bridge) reserveCloseLocked(id string, deleting bool) (func(), error) {
	if id == "" {
		return nil, &HTTPError{Code: 404, Msg: "暂无活动会话"}
	}
	if _, reserved := b.nativeTargets.Load(id); reserved {
		return nil, protocol.ErrBusy
	}
	s := b.sessions[id]
	if s == nil {
		return func() {}, nil
	}
	if s.compact != nil || s.switchingModel || s.historyWrite || s.closing || s.extensionUsers > 0 || s.hasActiveTerminal() {
		return nil, protocol.ErrBusy
	}
	if deleting && (s.loading > 0 || s.restoring != nil || s.Busy || s.AwaitingInput || queueHoldsWork(b.queueSnapshots[id])) {
		return nil, protocol.ErrBusy
	}
	s.closing = true
	s.historyWrite = deleting
	return func() {
		b.mu.Lock()
		s.closing = false
		s.historyWrite = false
		b.mu.Unlock()
	}, nil
}

// A visible deletion also excludes prompts, restores and first-time loads.
func (b *Bridge) reserveVisibleDelete(id string) (string, func(), error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !safeSessionID(id) {
		return "", nil, protocol.ErrInvalid
	}
	s := b.sessions[id]
	if s == nil {
		if _, reserved := b.nativeTargets.LoadOrStore(id, true); reserved {
			return "", nil, protocol.ErrBusy
		}
		return "", func() { b.nativeTargets.Delete(id) }, nil
	}
	if s.Cwd == "" {
		return "", nil, protocol.ErrConflict
	}
	release, err := b.reserveCloseLocked(id, true)
	return s.Cwd, release, err
}
