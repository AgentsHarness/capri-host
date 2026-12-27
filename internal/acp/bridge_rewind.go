package acp

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/AgentsHarness/capri-host/internal/grokapi"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (b *Bridge) rewindPoints(ctx context.Context, source protocol.HistorySource) (map[string]any, error) {
	if err := b.checkHistorySource(source); err != nil {
		return nil, err
	}
	b.mu.Lock()
	resident := b.sessions[source.ID] != nil && !b.sessions[source.ID].unloaded
	b.mu.Unlock()
	if !resident {
		return nil, fmt.Errorf("%w，请先重新打开会话", protocol.ErrConflict)
	}
	if err := b.acquireProcess(ctx); err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	raw, err := b.request(ctx, "_x.ai/rewind/points", map[string]any{kSessionID: source.ID}, 60*time.Second)
	if err != nil {
		return nil, err
	}
	return nativeResult(raw)
}

func (b *Bridge) checkpoints(ctx context.Context, source protocol.HistorySource) ([]capri.RewindPoint, error) {
	raw, err := b.rewindPoints(ctx, source)
	if err != nil {
		return nil, err
	}
	rows := grokapi.NormalizeRewindPoints(raw)
	original, ok := pick([]map[string]any{raw}, "points", "rewind_points", "rewindPoints").([]any)
	if !ok || len(rows) != len(original) {
		return nil, protocol.ErrConflict
	}
	points := make([]capri.RewindPoint, len(rows))
	if len(rows) == 0 {
		return points, nil
	}
	view, err := b.nativeTimeline(source)
	if err != nil {
		return nil, err
	}
	timeline := rewindTimeline(view)
	if len(rows) != len(timeline.promptStarts) {
		return nil, fmt.Errorf("%w，历史与原生回退点尚未同步，请刷新后重选", protocol.ErrConflict)
	}
	for i, start := range timeline.promptStarts {
		if first := &timeline.lines[timeline.order[start]]; first.hasPromptIndex && first.promptIndex != i {
			return nil, fmt.Errorf("%w，历史与原生回退点尚未同步，请刷新后重选", protocol.ErrConflict)
		}
	}
	revision := historyDigest(timeline.branchEntryID(source.ID, source.Cwd, len(rows)-1), timeline.conversationDigest(len(rows)), original)
	seen := make(map[int64]bool, len(rows))
	for _, row := range rows {
		index := row["index"].(int64)
		if index >= int64(len(rows)) || seen[index] {
			return nil, protocol.ErrConflict
		}
		seen[index] = true
		point := capri.RewindPoint{Index: int(index), Timestamp: row["timestamp"], HasFileChanges: row["hasFileChanges"] == true}
		point.Summary, _ = row["summary"].(string)
		point.EntryID = historyDigest(revision, timeline.branchEntryID(source.ID, source.Cwd, int(index)))
		points[index] = point
	}
	// Native restore spans the suffix. A prompt with no edits of its own
	// can still precede file changes that will be restored.
	for i := len(points) - 2; i >= 0; i-- {
		points[i].HasFileChanges = points[i].HasFileChanges || points[i+1].HasFileChanges
	}
	return points, nil
}

// rewindTimeline aligns surviving file-order updates with Grok's native rewind
// prompt_index space. Modern Grok sessions tag every rewindable prompt with
// update._meta.promptIndex (0, 1, ...) while omitting it on direct user shell
// commands (!cmd). When a direct shell command precedes promptIndex 0, the
// generic userRunTurnTracker counts it before seenMarker flips true; rebuild
// the surviving promptStarts and rewind_marker cuts from marked runs alone so
// rewind points stay 1-to-1 with native indices while still hashing all
// surviving messages into the revision digest.
func rewindTimeline(view *normalizedHistory) *normalizedHistory {
	firstMarked := -1
	for i := range view.lines {
		m := &view.lines[i]
		if m.isUserChunk && m.hasPromptIndex {
			firstMarked = m.promptIndex
			break
		}
	}
	if firstMarked != 0 {
		return view
	}
	out := make([]int, 0, len(view.lines))
	var promptStarts []int
	inMarked := false
	currentPI := -1
	for idx := range view.lines {
		m := &view.lines[idx]
		if m.isRewind {
			if m.hasRewindTarget && m.rewindTarget >= 0 && m.rewindTarget < len(promptStarts) {
				out = out[:promptStarts[m.rewindTarget]]
				promptStarts = promptStarts[:m.rewindTarget]
			}
			inMarked = false
			continue
		}
		if m.isUserChunk && m.hasPromptIndex {
			if !inMarked || m.promptIndex != currentPI {
				promptStarts = append(promptStarts, len(out))
				inMarked = true
				currentPI = m.promptIndex
			}
		} else {
			inMarked = false
		}
		out = append(out, idx)
	}
	return &normalizedHistory{
		lines:        view.lines,
		order:        out,
		promptStarts: promptStarts,
	}
}

// reserveRewind pins the session for a rewind operation. If the session is
// deferred/unloaded (e.g. opened via resumeLocal after /clone, /fork or idle
// unload), verify its native files first and restore it to resident before
// proceeding. Read-only listing shares extensionUsers and waits for an
// in-flight cold restore instead of reporting a running turn; preview and
// execute require exclusive historyWrite.
func (b *Bridge) reserveRewind(ctx context.Context, id, cwd string, write bool) (protocol.HistorySource, func(), error) {
	if err := b.pinProcess(ctx); err != nil {
		return protocol.HistorySource{}, nil, err
	}
	turnBusyLocked := func(st *SessionState) bool {
		return st.historyWrite || st.closing || st.compact != nil || st.switchingModel ||
			st.Busy || st.AwaitingInput || queueHoldsWork(b.queueSnapshots[id])
	}
	busyLocked := func(st *SessionState) bool {
		if turnBusyLocked(st) || st.loading > 0 {
			return true
		}
		return write && st.extensionUsers > 0
	}
	b.mu.Lock()
	for {
		s := b.sessions[id]
		if s == nil || cwd != "" && s.Cwd != cwd {
			b.mu.Unlock()
			b.unpinProcess()
			return protocol.HistorySource{}, nil, &HTTPError{Code: 404, Msg: "暂无活动会话或工作目录不匹配"}
		}
		if !safeSessionID(id) || id == "." {
			b.mu.Unlock()
			b.unpinProcess()
			return protocol.HistorySource{}, nil, protocol.ErrInvalid
		}
		if s.restoring != nil && !turnBusyLocked(s) {
			done := s.restoring
			b.mu.Unlock()
			select {
			case <-done:
			case <-ctx.Done():
				b.unpinProcess()
				return protocol.HistorySource{}, nil, ctx.Err()
			}
			b.mu.Lock()
			continue
		}
		if busyLocked(s) {
			b.mu.Unlock()
			b.unpinProcess()
			return protocol.HistorySource{}, nil, protocol.ErrBusy
		}
		source := protocol.HistorySource{ID: id, NativeID: id, Cwd: s.Cwd}
		if !s.unloaded {
			if write {
				s.historyWrite = true
				b.mu.Unlock()
				return source, func() {
					b.mu.Lock()
					s.historyWrite = false
					b.mu.Unlock()
					b.unpinProcess()
				}, nil
			}
			s.extensionUsers++
			b.mu.Unlock()
			return source, func() {
				b.mu.Lock()
				s.extensionUsers--
				b.mu.Unlock()
				b.unpinProcess()
			}, nil
		}
		// Hold extensionUsers while checking native files and restoring the
		// unloaded actor (ensureResident rejects s.historyWrite).
		s.extensionUsers++
		b.mu.Unlock()
		if err := b.checkHistorySource(source); err != nil {
			b.mu.Lock()
			s.extensionUsers--
			b.mu.Unlock()
			b.unpinProcess()
			return protocol.HistorySource{}, nil, err
		}
		if err := b.ensureResident(ctx, id); err != nil {
			b.mu.Lock()
			s.extensionUsers--
			b.mu.Unlock()
			b.unpinProcess()
			return protocol.HistorySource{}, nil, err
		}
		b.mu.Lock()
		if b.sessions[id] != s || s.unloaded {
			s.extensionUsers--
			b.mu.Unlock()
			b.unpinProcess()
			return protocol.HistorySource{}, nil, fmt.Errorf("%w，请先重新打开会话", protocol.ErrConflict)
		}
		if !write {
			if busyLocked(s) {
				s.extensionUsers--
				b.mu.Unlock()
				b.unpinProcess()
				return protocol.HistorySource{}, nil, protocol.ErrBusy
			}
			source.Cwd = s.Cwd
			b.mu.Unlock()
			return source, func() {
				b.mu.Lock()
				s.extensionUsers--
				b.mu.Unlock()
				b.unpinProcess()
			}, nil
		}
		s.extensionUsers--
		if busyLocked(s) {
			b.mu.Unlock()
			b.unpinProcess()
			return protocol.HistorySource{}, nil, protocol.ErrBusy
		}
		s.historyWrite = true
		source.Cwd = s.Cwd
		b.mu.Unlock()
		return source, func() {
			b.mu.Lock()
			s.historyWrite = false
			b.mu.Unlock()
			b.unpinProcess()
		}, nil
	}
}

func (b *Bridge) Rewind(ctx context.Context, req capri.RewindRequest) (capri.RewindResult, error) {
	var out capri.RewindResult
	source, release, err := b.reserveRewind(ctx, req.SessionID, req.Cwd, req.Action != capri.RewindActionList)
	if err != nil {
		return out, err
	}
	defer release()
	points, err := b.checkpoints(ctx, source)
	if err != nil {
		return out, err
	}
	if req.Action == capri.RewindActionList {
		out.Points = points
		return out, nil
	}
	for _, point := range points {
		if req.EntryID != "" && point.EntryID == req.EntryID {
			return b.applyRewind(ctx, source, point, req)
		}
	}
	return out, fmt.Errorf("%w，回退点已失效，请刷新后重选", protocol.ErrConflict)
}

func (b *Bridge) rewindRPC(ctx context.Context, id string, index int, mode string, force bool) (map[string]any, error) {
	raw, err := b.request(ctx, "_x.ai/rewind/execute", map[string]any{kSessionID: id, "targetPromptIndex": index, "mode": mode, "force": force}, 60*time.Second)
	if err != nil {
		return nil, err
	}
	if raw["result"] != nil {
		if raw["ok"] == false || raw["success"] == false || raw["cancelled"] == true || raw["error"] != nil {
			return nil, protocol.ErrConflict
		}
		raw, _ = raw["result"].(map[string]any)
	}
	target, ok := grokapi.PromptIndex(pick([]map[string]any{raw}, "target_prompt_index", "targetPromptIndex"))
	if !ok || int(target) != index || raw["mode"] != mode || raw["ok"] == false || raw["success"] != force || raw["cancelled"] == true || force && raw["error"] != nil && raw["error"] != "" {
		return nil, fmt.Errorf("%w，原生回退被拒绝或回执不匹配，请核对会话和工作区", protocol.ErrConflict)
	}
	return raw, nil
}

func (b *Bridge) applyRewind(ctx context.Context, source protocol.HistorySource, point capri.RewindPoint, req capri.RewindRequest) (capri.RewindResult, error) {
	var out capri.RewindResult
	files := req.Mode == capri.FilesOnly || req.Mode == capri.ConversationAndFiles
	if req.Action != capri.RewindActionExecute && req.Action != capri.RewindActionPreview ||
		req.Action == capri.RewindActionExecute && !req.Confirmed ||
		!files && (req.Mode != capri.ConversationOnly || req.Action == capri.RewindActionPreview) {
		return out, protocol.ErrInvalid
	}
	out.Mode, out.TargetPromptIndex = req.Mode, &point.Index
	var plan *rewindPlan
	if files {
		if !b.fileRewind.TryLock() {
			return out, protocol.ErrBusy
		}
		defer b.fileRewind.Unlock()
		if !point.HasFileChanges {
			return out, fmt.Errorf("%w，所选轮没有文件快照", protocol.ErrConflict)
		}
		var err error
		plan, err = b.readRewindPlan(source, point.Index)
		if err != nil {
			return out, err
		}
		defer plan.root.Close()
		preview, err := b.rewindRPC(ctx, source.ID, point.Index, req.Mode, false)
		if err != nil {
			return out, err
		}
		if err := plan.preview(preview, point.EntryID, &out); err != nil {
			return out, err
		}
		if req.Action == capri.RewindActionPreview {
			return out, nil
		}
		if req.PreviewID != out.PreviewID || len(out.Conflicts) > 0 && !req.ConfirmConflicts {
			return out, fmt.Errorf("%w，文件状态已变化或存在未确认的冲突，请重新预览", protocol.ErrConflict)
		}
	}
	raw, err := b.rewindRPC(ctx, source.ID, point.Index, req.Mode, true)
	if files {
		b.Broadcast(Event{kType: "git_head_changed", kSessionID: source.ID, "params": map[string]any{"cwd": source.Cwd, "filesChanged": true}})
		if err != nil {
			return out, fmt.Errorf("文件可能已部分改写，请核对工作区和会话：%w", err)
		}
	}
	if err != nil {
		return out, err
	}
	if files {
		reverted, ok := rewindPaths(pick([]map[string]any{raw}, "reverted_files", "revertedFiles"))
		out.RevertedFiles = plan.verified(reverted)
		if !ok || !slices.Equal(reverted, out.RevertedFiles) || len(reverted) != len(plan.before) {
			out.Warning = "原生已执行回退，部分文件恢复失败或无法核实，请检查工作区。"
		}
	}
	if req.Mode != capri.FilesOnly {
		out.PromptText, _ = pick([]map[string]any{raw}, "prompt_text", "promptText").(string)
		b.mu.Lock()
		if s := b.sessions[source.ID]; s != nil {
			s.usageUsed = 0
			s.Context = nil
		}
		b.mu.Unlock()
		b.Broadcast(Event{kType: "session_rewound", kSessionID: source.ID, "targetPromptIndex": point.Index})
		b.broadcastRosterChange()
	}
	return out, nil
}
