package runtime

import (
	"context"
	"slices"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// IdleForUpdate checks every runtime, including inactive sessions and
// peers being opened. An unloaded session by itself does not hold up a restart.
func (manager *Manager) IdleForUpdate() bool {
	for _, store := range manager.registry.Load().stores {
		if probe, ok := store.(interface{ IdleForUpdate() bool }); ok {
			if !probe.IdleForUpdate() {
				return false
			}
			continue
		}
		state := store.Snapshot()
		if state.Busy || state.Booting || len(state.PendingRequests) != 0 {
			return false
		}
	}
	for _, current := range manager.all() {
		if !current.op.TryLock() {
			return false
		}
		current.mu.Lock()
		idle := current.noWorkLocked()
		current.mu.Unlock()
		current.op.Unlock()
		if !idle {
			return false
		}
	}
	return true
}

// Called with mu held. A paused follow-up or a reply being written still
// belongs to the peer. Pi can also hold shell history before its first chat.
func (current *session) idleLocked() bool {
	return current.peer != nil && !current.closed && current.noWorkLocked()
}

func (current *session) noWorkLocked() bool {
	return current.active == nil &&
		current.compactAt.IsZero() && !current.settling && len(current.queue) == 0 &&
		len(current.pending) == 0 && current.replying == 0 && current.liveUpdates.Len() == 0 && !current.hasLiveResources()
}

func (current *session) hasLiveResources() bool {
	provider, ok := current.peer.(interface{ KeepAlive() bool })
	return ok && provider.KeepAlive()
}

func (current *session) touchIdleLocked() {
	if !current.idleLocked() {
		return
	}
	current.lastUse = time.Now()
	// Coalesce notifications. Never block an agent's stdout reader on Close.
	select {
	case current.manager.idleChanged <- struct{}{}:
	default:
	}
}

// Signal after releasing op, so the collector can immediately inspect a
// newly opened peer. A prompt still being dispatched is not idle.
func (current *session) endOp() {
	current.mu.Lock()
	defer current.mu.Unlock()
	current.op.Unlock()
	current.touchIdleLocked()
}

// The caller may have picked this peer before a new turn, approval or
// foreground load. Check again and detach in the same critical section.
func (current *session) evict(before time.Time) bool {
	if !current.op.TryLock() {
		return false
	}
	defer current.op.Unlock()
	if !current.statsMu.TryLock() {
		return false
	}
	current.mu.Lock()
	if !current.idleLocked() || current.lastUse.After(before) {
		current.mu.Unlock()
		current.statsMu.Unlock()
		return false
	}
	peer := current.detachLocked("Agent 进程已停止")
	current.mu.Unlock()
	current.statsMu.Unlock()
	peer.Close()
	return true
}

type idlePeer struct {
	session *session
	lastUse time.Time
}

// Collect runs one supervisor per host. Only resident peers participate,
// even if a driver discovered thousands of sessions on disk.
func (manager *Manager) Collect(ctx context.Context, defaultIdle time.Duration) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-manager.idleChanged:
		case <-timer.C:
		}
		timer.Reset(manager.collectIdle(ctx, defaultIdle))
	}
}

func (manager *Manager) collectIdle(ctx context.Context, defaultIdle time.Duration) time.Duration {
	const retry = 250 * time.Millisecond
	pools := make(map[string][]idlePeer)
	next := time.Now().Add(time.Minute)
	manager.residents.Range(func(key, _ any) bool {
		current := key.(*session)
		current.mu.Lock()
		defer current.mu.Unlock()
		if !current.idleLocked() {
			return ctx.Err() == nil
		}
		if !current.op.TryLock() {
			// File-only operations also hold op but don't refresh lastUse.
			if recheck := time.Now().Add(retry); recheck.Before(next) {
				next = recheck
			}
			return ctx.Err() == nil
		}
		current.op.Unlock()
		kind := current.record.Runtime
		pools[kind] = append(pools[kind], idlePeer{current, current.lastUse})
		return ctx.Err() == nil
	})
	changed := false
	for kind, pool := range pools {
		limit, timeout := len(pool), defaultIdle
		if policy, ok := manager.registry.Load().drivers[kind].(protocol.IdlePolicy); ok {
			limit, timeout = policy.IdleLimits()
		}
		if len(pool) > limit {
			slices.SortFunc(pool, func(a, b idlePeer) int { return a.lastUse.Compare(b.lastUse) })
		}
		for i, candidate := range pool {
			if ctx.Err() != nil {
				return time.Until(next)
			}
			expires := candidate.lastUse.Add(timeout)
			if i < len(pool)-limit || !expires.After(time.Now()) {
				if candidate.session.evict(candidate.lastUse) {
					changed = true
					continue
				}
				expires = time.Now().Add(retry)
			}
			if expires.Before(next) {
				next = expires
			}
		}
	}
	if changed {
		manager.bus.Publish(capri.Event{"type": "sessions_changed"})
	}
	return time.Until(next)
}
