package acp

import (
	"context"
	"log"
	"sync"
	"time"
)

const idleStopGrace = 5 * time.Second

// Pin before inspecting residency. Once EOF is committed, callers must see
// the unloaded roster and use the next process, even if the old PID is live.
func (b *Bridge) pinProcess(ctx context.Context) error {
	b.mu.Lock()
	for b.stopping != nil {
		done := b.stopping
		b.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done:
		}
		b.mu.Lock()
	}
	b.processUsers++
	b.mu.Unlock()
	return nil
}

func (b *Bridge) unpinProcess() {
	b.mu.Lock()
	b.processUsers--
	b.idleSince = time.Now()
	b.mu.Unlock()
}

// Hold the reservation through the RPC and its roster updates, including
// the gap between a successful boot and registration in pending.
func (b *Bridge) acquireProcess(ctx context.Context) error {
	if err := b.pinProcess(ctx); err != nil {
		return err
	}
	if err := b.ensureBooted(ctx); err != nil {
		b.unpinProcess()
		return err
	}
	return nil
}

func hasPending(m *sync.Map) bool {
	found := false
	m.Range(func(_, _ any) bool {
		found = true
		return false
	})
	return found
}

// Focus and the last-session pointer intentionally do not count as work.
// Observed turns and queues can precede the corresponding roster row.
func (b *Bridge) processBusyLocked() bool {
	if b.processUsers != 0 || hasPending(&b.pending) || hasPending(&b.clientReqs) || len(b.pinnedGoalSessionIDsLocked()) != 0 {
		return true
	}
	for _, s := range b.sessions {
		if s.hasWork() {
			return true
		}
	}
	for _, turn := range b.turns {
		if turn != nil && turn.open {
			return true
		}
	}
	for _, queue := range b.queueSnapshots {
		if queueHoldsWork(queue) {
			return true
		}
	}
	for _, tools := range b.liveTools {
		if tools != nil && len(tools.openCalls) > 0 {
			return true
		}
	}
	return false
}

// IdleForUpdate includes work that has no visible turn yet, such as a
// queued follow-up or a background terminal.
func (b *Bridge) IdleForUpdate() bool {
	b.goal.mu.Lock()
	defer b.goal.mu.Unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	return !b.booting && b.stopping == nil && !b.processBusyLocked()
}

// Caller holds goal.mu and mu. Busy sweeps discard the old interval. Short
// operations between sweeps also advance idleSince at their completion.
func (b *Bridge) idleExpiredLocked(now time.Time) bool {
	if b.cmd == nil || b.stdin == nil || b.booting || !b.bootOK || b.stopping != nil {
		return false
	}
	if b.processBusyLocked() {
		b.idleSince = time.Time{}
		return false
	}
	if b.idleSince.IsZero() {
		b.idleSince = now
	}
	return now.Sub(b.idleSince) >= b.cfg.GrokProcessIdleTimeout
}

func (b *Bridge) sweepIdleProcess(ctx context.Context, now time.Time) {
	if b.cfg.GrokProcessIdleTimeout <= 0 || ctx.Err() != nil {
		return
	}
	b.goal.mu.Lock()
	b.mu.Lock()
	if !b.idleExpiredLocked(now) {
		b.mu.Unlock()
		b.goal.mu.Unlock()
		return
	}
	cmd := b.cmd
	var probes []unloadCandidate
	for id, s := range b.sessions {
		if !s.unloaded && s.backgroundTasks == nil && s.Cwd != "" {
			probes = append(probes, unloadCandidate{id: id, cwd: s.Cwd})
		}
	}
	b.mu.Unlock()
	b.goal.mu.Unlock()

	// The legacy updates.jsonl / open-log probe may block. Never hold a
	// lifecycle or stdout lock across it. Revalidate before sending EOF.
	for _, p := range probes {
		tasks, err := b.sessionRunningTasks(ctx, p.id, p.cwd)
		if err != nil || len(tasks) > 0 {
			b.mu.Lock()
			if b.cmd == cmd {
				b.idleSince = time.Time{}
			}
			b.mu.Unlock()
			return
		}
	}
	b.agentMessageMu.Lock()
	b.clientReqMu.Lock()
	b.goal.mu.Lock()
	b.mu.Lock()
	stdin := b.stdin
	var done chan struct{}
	if ctx.Err() == nil && b.cmd == cmd && b.idleExpiredLocked(now) {
		done = make(chan struct{})
		b.stopping = done
		b.stdin = nil
		if b.cancelRd != nil {
			b.cancelRd()
		}
		b.seenClientRequests = nil
	}
	b.mu.Unlock()
	b.goal.mu.Unlock()
	b.clientReqMu.Unlock()
	b.agentMessageMu.Unlock()
	if done == nil {
		return
	}

	_ = stdin.Close()
	timer := time.NewTimer(idleStopGrace)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		log.Printf("[Capri-host] grok pid=%d did not exit after EOF, killing", cmd.Process.Pid)
		if err := cmd.Process.Kill(); err == nil {
			<-done
		}
	}
}

// Called by the sole Wait owner with mu held. Keep attachments (including
// their Done channels), focus, disk history, and accepted prompt IDs intact.
func (b *Bridge) finishIdleStopLocked() {
	for id, s := range b.sessions {
		if !s.unloaded {
			s.restorePermission = s.permissionMode
		}
		if s.restorePermission == "" {
			s.restorePermission = b.permMode
		}
		b.markUnloadedLocked(id)
		s.compactEnded = false
	}
	clear(b.turns)
	clear(b.liveTools)
	clear(b.usageLastUsed)
	b.queueSnapshots, b.queueEdits, b.commandUpdates = nil, nil, nil
	b.cmd, b.cancelRd = nil, nil
	b.ready, b.bootOK = false, false
	b.agentInfo, b.authMeta = nil, nil
	b.standby = true
	close(b.stopping)
	b.stopping = nil
}
