package acp

import (
	"context"
	"log"
	"sort"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// DefaultResidentCap is how many sessions stay loaded in grok when
// GrokConfig.ResidentCap is left at zero. Capri-host is a long-lived
// stdio client, so grok never idle-unloads on disconnect; the host
// enforces the cap instead.
const DefaultResidentCap = 4

const idleUnloadSweepInterval = 30 * time.Second

type unloadCandidate struct {
	id         string
	cwd        string
	lastActive int64
	created    int64
}

func (b *Bridge) residentCap() int {
	if b.cfg.ResidentCap < 0 {
		return 0
	}
	if b.cfg.ResidentCap == 0 {
		return DefaultResidentCap
	}
	return b.cfg.ResidentCap
}

// RunIdleUnload shares one ticker between independent process and session limits.
func (b *Bridge) RunIdleUnload(ctx context.Context) {
	if b.residentCap() <= 0 && b.cfg.GrokProcessIdleTimeout <= 0 {
		return
	}
	ticker := time.NewTicker(idleUnloadSweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			b.refreshTerminals(ctx)
			b.refreshSubagentTargets(ctx)
			b.sweepIdleProcess(ctx, time.Now())
			if n := b.SweepIdleUnload(ctx); n > 0 {
				log.Printf("[Capri-host] idle-unload: 卸掉 %d 个空闲会话（grok resident 上限 %d）", n, b.residentCap())
			}
		}
	}
}

func (b *Bridge) refreshSubagentTargets(ctx context.Context) {
	b.mu.Lock()
	var parents []string
	for id, s := range b.sessions {
		if !s.unloaded && !s.Busy && !s.closing && len(s.messageTargets) > 0 {
			parents = append(parents, id)
		}
	}
	b.mu.Unlock()
	if len(parents) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for _, id := range parents {
		if ctx.Err() != nil {
			return
		}
		_, _ = b.ActivitySubagents(ctx, protocol.HistorySource{ID: id})
	}
}

// SweepIdleUnload closes grok-resident actors for idle sessions over the
// cap. Roster rows stay so session/list still shows them as idle; a later
// load/prompt session/load's them back. Returns how many were unloaded.
func (b *Bridge) SweepIdleUnload(ctx context.Context) int {
	if ctx.Err() != nil {
		return 0
	}
	capN := b.residentCap()
	if capN <= 0 {
		return 0
	}
	b.mu.Lock()
	ready := (b.ready || b.bootOK) && b.stdin != nil && b.stopping == nil
	b.mu.Unlock()
	if !ready {
		return 0
	}

	goalSIDs := b.pinnedGoalSessionIDs()
	b.mu.Lock()
	nResident, unpinned := b.idleUnloadPoolLocked(goalSIDs)
	b.mu.Unlock()
	if nResident <= capN {
		return 0
	}
	need := nResident - capN

	var ok []unloadCandidate
	for _, c := range unpinned {
		if b.sessionHasLiveBg(c.cwd, c.id) {
			continue
		}
		ok = append(ok, c)
	}
	sort.Slice(ok, func(i, j int) bool {
		if ok[i].lastActive != ok[j].lastActive {
			return ok[i].lastActive < ok[j].lastActive
		}
		if ok[i].created != ok[j].created {
			return ok[i].created < ok[j].created
		}
		return ok[i].id < ok[j].id
	})
	if len(ok) > need {
		ok = ok[:need]
	}

	n := 0
	for _, c := range ok {
		if ctx.Err() != nil {
			break
		}
		if err := b.unloadResident(ctx, c.id); err != nil {
			log.Printf("[Capri-host] idle-unload %s: %v", c.id, err)
			continue
		}
		n++
	}
	if n > 0 {
		b.broadcastRosterChange()
	}
	return n
}

// pinnedGoalSessionIDs returns the sessions whose goal loop is live and
// not terminal. Every such session is pinned against idle unload; goals
// are per session, so this is a set rather than one session id.
func (b *Bridge) pinnedGoalSessionIDs() map[string]bool {
	b.goal.mu.Lock()
	defer b.goal.mu.Unlock()
	return b.pinnedGoalSessionIDsLocked()
}

func (b *Bridge) pinnedGoalSessionIDsLocked() map[string]bool {
	if len(b.goal.runs) == 0 {
		return nil
	}
	pinned := make(map[string]bool, len(b.goal.runs))
	for sid, run := range b.goal.runs {
		if run == nil || !run.loopOn || run.g == nil {
			continue
		}
		switch run.g.Status {
		case goalComplete, goalCleared, goalBudgetLimited:
			continue
		}
		pinned[sid] = true
	}
	return pinned
}

// idleUnloadPoolLocked returns the current grok-resident count and the
// sessions that are eligible to close (not busy / awaiting / focused /
// last-session / goal / a queue that still holds work). Caller holds b.mu.
func (b *Bridge) idleUnloadPoolLocked(goalSIDs map[string]bool) (resident int, unpinned []unloadCandidate) {
	for id, s := range b.sessions {
		if s == nil || s.unloaded {
			continue
		}
		resident++
		if b.sessionPinnedLocked(id, s, goalSIDs) {
			continue
		}
		last := s.LastActiveAt
		if last == 0 {
			last = s.CreatedAt
		}
		unpinned = append(unpinned, unloadCandidate{
			id:         id,
			cwd:        s.Cwd,
			lastActive: last,
			created:    s.CreatedAt,
		})
	}
	return resident, unpinned
}

func hasRunningTask(tasks []any) bool {
	for _, raw := range tasks {
		if task, ok := raw.(map[string]any); ok && task["status"] == "running" {
			return true
		}
	}
	return false
}

func (s *SessionState) hasWork() bool {
	return s.Busy || s.busyCount > 0 || s.AwaitingInput || s.compact != nil ||
		s.historyWrite || s.switchingModel || s.loading > 0 || s.closing || s.extensionUsers > 0 || s.hasActiveTerminal() ||
		len(s.liveTasks) != 0 || len(s.messageTargets) != 0 || hasRunningTask(s.backgroundTasks)
}

func (b *Bridge) sessionPinnedLocked(id string, s *SessionState, goalSIDs map[string]bool) bool {
	if s.hasWork() {
		return true
	}
	if tools := b.liveTools[id]; tools != nil && len(tools.openCalls) > 0 {
		return true
	}
	if w := b.turns[id]; w != nil && w.open {
		return true
	}
	if id == b.activeSessionID || id == b.lastSessionID {
		return true
	}
	if goalSIDs[id] {
		return true
	}
	if queueHoldsWork(b.queueSnapshots[id]) {
		return true
	}
	return false
}

// queueHoldsWork reports whether a cached x.ai/queue/changed snapshot still
// has work that must stay grok-resident: pending entries, or a running
// prompt id. A post-turn empty snapshot ({entries:[], sessionId}) has
// keys, so len(q)>0 would pin every session that ever prompted — that is
// not work.
func queueHoldsWork(q map[string]any) bool {
	if len(q) == 0 {
		return false
	}
	for _, k := range []string{"runningPromptId", "running_prompt_id"} {
		if s, ok := q[k].(string); ok && s != "" {
			return true
		}
	}
	for _, k := range []string{"entries", "items", "queue"} {
		if arr, ok := q[k].([]any); ok && len(arr) > 0 {
			return true
		}
	}
	return false
}

func (b *Bridge) sessionHasLiveBg(cwd, sessionID string) bool {
	if cwd == "" || sessionID == "" {
		return false
	}
	tasks, err := b.SessionRunningTasks(sessionID, cwd)
	return err == nil && len(tasks) > 0
}

// unloadResident asks grok to session/close one idle session and demotes
// the host row (keep listed, HasSession stays true). It refuses if the
// session became pinned between pick and close.
func (b *Bridge) unloadResident(ctx context.Context, sessionID string) error {
	if err := b.pinProcess(ctx); err != nil {
		return err
	}
	defer b.unpinProcess()
	goalSIDs := b.pinnedGoalSessionIDs()
	b.mu.Lock()
	s := b.sessions[sessionID]
	if s == nil || s.unloaded || b.sessionPinnedLocked(sessionID, s, goalSIDs) {
		b.mu.Unlock()
		return nil
	}
	cwd := s.Cwd
	b.mu.Unlock()
	if b.sessionHasLiveBg(cwd, sessionID) {
		return nil
	}

	release, err := b.reserveClose(sessionID)
	if err != nil {
		return err
	}
	defer release()
	if _, err := b.request(ctx, "session/close", map[string]any{
		kSessionID: sessionID,
	}, 30*time.Second); err != nil {
		return err
	}
	b.releaseExitedTerminals(ctx, sessionID)

	b.mu.Lock()
	b.markUnloadedLocked(sessionID)
	b.mu.Unlock()
	return nil
}

// markUnloadedLocked demotes a roster row after grok session/close.
// Does not forget the session, last-session pointer, or active id.
func (b *Bridge) markUnloadedLocked(sessionID string) {
	delete(b.commandUpdates, sessionID)
	s := b.sessions[sessionID]
	if s == nil {
		return
	}
	s.unloaded = true
	s.liveTasks = nil
	s.messageTargets = nil
	s.terminals = nil
	s.backgroundTasks = nil
	s.Busy = false
	s.busyCount = 0
	s.AwaitingInput = false
	b.closeTurnLocked(sessionID)
	if b.queueSnapshots != nil {
		delete(b.queueSnapshots, sessionID)
		delete(b.queueEdits, sessionID)
	}
	if b.usageLastUsed != nil {
		delete(b.usageLastUsed, sessionID)
	}
	if b.liveTools != nil {
		delete(b.liveTools, sessionID)
	}
	b.genRate.discard(sessionID)
}
