package acp

import (
	"context"
	"time"

	"github.com/AgentsHarness/capri-hub/wire/session"
)

type ListSessionsOpts = session.ListSessionsOpts

// ListSessions enriches Grok's local Build history with live state and task badges.
func (b *Bridge) ListSessions(ctx context.Context, opts ...ListSessionsOpts) ([]any, string, map[string]any, error) {
	var opt ListSessionsOpts
	if len(opts) > 0 {
		opt = opts[0]
	}
	sessions, nextCursor, meta, err := b.sessionPage(ctx, opt)
	if err != nil {
		return nil, "", nil, err
	}

	// Snapshot the live per-session state under the lock (cheap), then run
	// the census file reads and the lsof probe OUTSIDE it: sessionTaskCensus
	// reads each session's updates.jsonl and probeOrphanPaths spawns lsof
	// (bounded at 5s) — holding b.mu across that would stall every other
	// session's event handling (state writes take b.mu) for the whole probe.
	type liveState struct {
		live          bool // session is in the live roster (b.sessions)
		state         string
		busy          bool
		awaitingInput bool
		lastActiveAt  int64
		title         string
		updatedAt     string
		modelID       string
		effort        string
		// turnOpen / turnSeenAt: the agent-observed turn, which is also what
		// stands in for sessions this host process never created/loaded
		// (they have no roster entry, hence no prompt counter).
		turnOpen   bool
		turnSeenAt int64
		turnKnown  bool
	}
	states := make(map[string]*liveState, len(sessions))
	b.mu.Lock()
	settled := b.settleTurnsLocked(time.Now().UnixMilli())
	for _, it := range sessions {
		m, ok := it.(map[string]any)
		if !ok {
			continue
		}
		sid, _ := m[kSessionID].(string)
		st := &liveState{state: "idle"}
		if w := b.turns[sid]; w != nil {
			st.turnOpen = w.open
			st.turnSeenAt = w.seenAt
			st.turnKnown = true
		}
		if s := b.sessions[sid]; s != nil && !s.unloaded {
			state := s.public()
			st.live = true
			st.state = state.State()
			st.modelID, st.effort = state.CurrentModelID, state.ReasoningEffort
			st.busy = s.Busy
			st.awaitingInput = s.AwaitingInput
			st.lastActiveAt = s.LastActiveAt
			// Host-side title/updatedAt win over the agent list when the
			// session is live (agent may not persist them yet).
			st.title = s.Title
			st.updatedAt = s.UpdatedAt
		}
		states[sid] = st
	}
	b.mu.Unlock()
	if settled {
		// Observed turns expired: the badge moved, tell clients to refetch.
		b.broadcastRosterChange()
	}

	// [bg] badge census: scan each session's persisted updates for task
	// events (best-effort; missing files stay unbadged). Orphan log paths
	// are collected per session and probed in ONE lsof call afterwards.
	// Lock-free: only touches the freshly-fetched session items and
	// immutable config (grokHome).
	census := make(map[censusKey]TaskSummary, len(sessions))
	orphans := make(map[censusKey][]string, len(sessions))
	for _, it := range sessions {
		m, ok := it.(map[string]any)
		if !ok {
			continue
		}
		sid, _ := m[kSessionID].(string)
		cwd, _ := m["cwd"].(string)
		if sid == "" || cwd == "" {
			continue
		}
		sum, ps := b.sessionTaskCensusCached(b.grokHome(), cwd, sid)
		census[censusKey{sid, cwd}] = sum
		if len(ps) > 0 && safeSessionID(sid) && sid != "." {
			updates := sessionUpdatesFile(b.grokHome(), cwd, sid)
			for _, path := range ps {
				if validActivityLog(updates, path) {
					orphans[censusKey{sid, cwd}] = append(orphans[censusKey{sid, cwd}], path)
				}
			}
		}
	}
	open := probeOrphanPaths(orphans)

	for _, it := range sessions {
		m, ok := it.(map[string]any)
		if !ok {
			continue
		}
		sid, _ := m[kSessionID].(string)
		st := states[sid]
		switch {
		case st != nil && st.live:
			m["status"] = map[string]any{
				"state":         st.state,
				"busy":          st.busy,
				"awaitingInput": st.awaitingInput,
				"lastActiveAt":  st.lastActiveAt,
			}
			if st.title != "" {
				m[kTitle] = st.title
			}
			if st.updatedAt != "" {
				m[kUpdatedAt] = st.updatedAt
			}
			if st.modelID != "" {
				m["currentModelId"] = st.modelID
			}
			if st.effort != "" {
				m["reasoningEffort"] = st.effort
			}
		case st != nil && st.turnOpen:
			// The session is not in this host's roster (another client
			// started its turn, or the agent lists a session this process
			// never created/loaded), so there is no prompt counter to read —
			// but the agent's own update stream says it is working. Report
			// what was observed rather than assert idle; awaiting-input is
			// roster state, so it stays false here.
			m["status"] = map[string]any{
				"state":         "active",
				"busy":          true,
				"awaitingInput": false,
				"lastActiveAt":  st.turnSeenAt,
			}
		default:
			status := map[string]any{"state": "idle", "busy": false, "awaitingInput": false}
			if st != nil && st.turnKnown && st.turnSeenAt > 0 {
				status["lastActiveAt"] = st.turnSeenAt
			}
			m["status"] = status
		}
		cwd, _ := m["cwd"].(string)
		if sum, ok := census[censusKey{sid, cwd}]; ok {
			sum = applyProbe(sum, orphans[censusKey{sid, cwd}], open)
			m["hasTasks"] = sum.HasTasks
			m["bgCount"] = sum.BgCount
			m["bgRunning"] = sum.BgRunning
		}
	}
	return sessions, nextCursor, meta, nil
}

// SessionStateOf returns the host-side live state of one session (nil if
// the session is not in the roster). For sessions only known to the agent
// (never created/loaded in this process), the caller falls back to
// session/list-derived data.
func (b *Bridge) SessionStateOf(sessionID string) *session.SessionState {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.sessions[sessionID]
	if s == nil {
		return nil
	}
	cp := s.public()
	cp.RuntimeMode = b.sessionModeLocked(s)
	return &cp
}

// SessionInfo returns live details for the specified roster entry.
func (b *Bridge) SessionInfo(sessionID string) *SessionInfoDetail {
	b.mu.Lock()
	defer b.mu.Unlock()
	act := b.sessions[sessionID]
	if act == nil {
		return nil
	}
	d := &SessionInfoDetail{
		SessionID:   act.SessionID,
		Title:       act.Title,
		Cwd:         act.Cwd,
		UpdatedAt:   act.UpdatedAt,
		State:       act.State(),
		Busy:        act.Busy,
		ContextUsed: act.usageUsed,
		ContextSize: act.usageSize,
		GitBranch:   act.gitBranch,
		GitWorktree: act.gitWorktree,
		GitMainRepo: act.gitMainRepo,
		HostID:      b.hostID,
		HostName:    b.hostName,
		HomeDir:     b.homeDir,
	}
	// Model from SessionModelState: {currentModelId, availableModels:[…]}.
	m, ok := act.models.(map[string]any)
	if !ok {
		return d
	}
	catalog := grokCatalog(m)
	if catalog.CurrentModelID == "" {
		return d
	}
	mi := &ModelInfo{ModelID: catalog.CurrentModelID, ReasoningEffort: catalog.ReasoningEffort}
	for _, row := range catalog.AvailableModels {
		if row.ModelID != mi.ModelID {
			continue
		}
		mi.Name, mi.ContextWindow = row.Name, row.ContextWindow
		if row.ContextWindowSelection > 0 {
			mi.ContextWindow = row.ContextWindowSelection
		}
		if mi.ContextWindow > 0 {
			d.ContextSize = mi.ContextWindow
		}
		break
	}
	d.Model = mi
	return d
}
