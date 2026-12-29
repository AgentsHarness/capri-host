package acp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Pin a live attachment, including its cwd, while taking a snapshot or
// rewinding. Never focus an unloaded session as a side effect of branching.
func (b *Bridge) reserveHistory(id, cwd string) (protocol.HistorySource, func(), error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var source protocol.HistorySource
	s := b.sessions[id]
	if s == nil || cwd != "" && s.Cwd != cwd {
		return source, nil, &HTTPError{Code: 404, Msg: "暂无活动会话或工作目录不匹配"}
	}
	if !safeSessionID(id) || id == "." {
		return source, nil, protocol.ErrInvalid
	}
	if s.historyWrite || s.loading > 0 || s.closing || s.extensionUsers > 0 || s.compact != nil || s.switchingModel || s.Busy || s.AwaitingInput || queueHoldsWork(b.queueSnapshots[id]) {
		return source, nil, protocol.ErrBusy
	}
	s.historyWrite = true
	source = protocol.HistorySource{ID: id, NativeID: id, Cwd: s.Cwd}
	return source, func() { b.mu.Lock(); s.historyWrite = false; b.mu.Unlock() }, nil
}

func nativeResult(raw map[string]any) (map[string]any, error) {
	for {
		if raw == nil || raw["ok"] == false || raw["success"] == false || raw["cancelled"] == true {
			return nil, protocol.ErrConflict
		}
		if failure := raw["error"]; failure != nil && failure != false && failure != "" {
			return nil, fmt.Errorf("%w，%v", protocol.ErrConflict, failure)
		}
		if _, wrapped := raw["result"]; !wrapped {
			return raw, nil
		}
		raw, _ = raw["result"].(map[string]any)
	}
}

func historyDigest(parts ...any) string {
	data, _ := json.Marshal(parts)
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:16])
}

// Bind a locator to a surviving native record, not its position in the
// visible page. Line rank distinguishes a repeated prompt after rewind.
func (view *normalizedHistory) branchEntryID(id, cwd string, turn int) string {
	start := view.promptStarts[turn]
	first := &view.lines[view.order[start]]
	end := len(view.order)
	if turn+1 < len(view.promptStarts) {
		end = view.promptStarts[turn+1]
	}
	// One native prompt can span several text/image chunks. Preserve the
	// existing identity of single-chunk prompts and stop at the next run.
	var continuation [][16]byte
	for _, idx := range view.order[start+1 : end] {
		chunk := &view.lines[idx]
		if !chunk.isUserChunk || chunk.hasPromptIndex != first.hasPromptIndex {
			break
		}
		continuation = append(continuation, chunk.promptDigest)
	}
	if len(continuation) == 0 {
		return historyDigest(id, cwd, first.line, first.promptDigest)
	}
	return historyDigest(id, cwd, first.line, first.promptDigest, continuation)
}

func (b *Bridge) nativeTimeline(source protocol.HistorySource) (*normalizedHistory, error) {
	if !safeSessionID(source.ID) || source.ID == "." || !filepath.IsAbs(source.Cwd) {
		return nil, protocol.ErrInvalid
	}
	// Grok forks use the surviving *file* order. Do not scan other workspaces
	// for a similarly named session or infer ordinals from projected chunks.
	lines, err := readUpdateLineMeta(sessionUpdatesFile(b.grokHome(), source.Cwd, source.ID), true)
	if err != nil {
		return nil, fmt.Errorf("%w，无法核对原生历史，请重新载入会话", protocol.ErrConflict)
	}
	for _, line := range lines {
		if line.isRewind && (!line.hasRewindTarget || line.rewindTarget < 0) {
			return nil, fmt.Errorf("%w，原生历史记录不完整，无法核实起点", protocol.ErrConflict)
		}
	}
	return fileOrderHistory(lines), nil
}

func (b *Bridge) checkHistorySource(source protocol.HistorySource) error {
	return checkHistoryFiles(filepath.Dir(sessionUpdatesFile(b.grokHome(), source.Cwd, source.ID)))
}

// Native rewinds can update more than the visible timeline, including when
// rebuilding a compacted fork. Some older sessions lack optional logs.
func checkHistoryFiles(dir string) error {
	for _, name := range []string{
		"updates.jsonl", "chat_history.jsonl", "rewind_points.jsonl", "events.jsonl", "summary.json",
		"plan.md", "plan.json", "plan_mode.json", "signals.json", "usage.json", "tool_state.json", "announcement_state.json",
	} {
		file, err := openSessionFile(dir, filepath.Join(dir, name))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("%w，无法核实原生会话文件 %s", protocol.ErrConflict, name)
		}
		file.Close()
	}
	return nil
}

func (view *normalizedHistory) locate(source protocol.HistorySource, entryID string) (int, error) {
	for i := range view.promptStarts {
		if view.branchEntryID(source.ID, source.Cwd, i) == entryID {
			return i, nil
		}
	}
	return 0, fmt.Errorf("%w，历史起点已失效，请刷新后重选", protocol.ErrConflict)
}

// Check every surviving user and assistant chunk, including images and
// follow-up chunks. Short previews and repeated questions cannot prove a cut.
func (view *normalizedHistory) conversationDigest(turns int) [32]byte {
	end := len(view.order)
	if turns < len(view.promptStarts) {
		end = view.promptStarts[turns]
	}
	digest := sha256.New()
	for _, index := range view.order[:end] {
		line := &view.lines[index]
		if line.messageDigest == [16]byte{} {
			continue
		}
		if line.isUserChunk {
			digest.Write([]byte{1})
		} else {
			digest.Write([]byte{2})
		}
		digest.Write(line.messageDigest[:])
	}
	return [32]byte(digest.Sum(nil))
}

func (b *Bridge) Branch(ctx context.Context, source protocol.HistorySource, action capri.BranchAction, entryID string) (protocol.BranchResult, error) {
	var out protocol.BranchResult
	if action == capri.BranchActionList {
		view, err := b.nativeTimeline(source)
		if err != nil {
			return out, err
		}
		out.Data.Messages = make([]capri.BranchMessage, len(view.promptStarts))
		for i := range view.promptStarts {
			out.Data.Messages[i] = capri.BranchMessage{
				EntryID: view.branchEntryID(source.ID, source.Cwd, i),
				Text:    protocol.BranchPreview(view.promptPreviews[i]),
			}
		}
		return out, nil
	}
	if action != capri.BranchActionClone && action != capri.BranchActionFork {
		return out, protocol.ErrUnsupported
	}
	current, release, err := b.reserveHistory(source.ID, source.Cwd)
	if err != nil {
		return out, err
	}
	defer release()
	view, err := b.nativeTimeline(current)
	if err != nil {
		return out, err
	}
	expected := len(view.promptStarts)
	var target *int
	if action == capri.BranchActionFork {
		index, err := view.locate(current, entryID)
		if err != nil {
			return out, err
		}
		target = &index
		expected = index + 1
	}
	res, err := b.forkNative(ctx, current, target, view)
	if err != nil {
		return out, err
	}
	id, _ := res["newSessionId"].(string)
	child := protocol.HistorySource{ID: id, NativeID: id, Cwd: current.Cwd}
	out.Session = &protocol.DiscoveredSession{HistorySource: child}
	if res["warning"] != nil {
		out.Data.Warning, _ = res["warning"].(string)
		return out, nil
	}
	actual, err := b.nativeTimeline(child)
	if err != nil || len(actual.promptStarts) != expected || actual.conversationDigest(expected) != view.conversationDigest(expected) {
		out.Data.Warning = "子会话已创建，原生历史边界尚未核实，请从历史列表检查"
	}
	return out, nil
}

func (b *Bridge) forkNative(ctx context.Context, source protocol.HistorySource, target *int, view *normalizedHistory) (map[string]any, error) {
	if err := b.checkHistorySource(source); err != nil {
		return nil, err
	}
	p := map[string]any{"sourceSessionId": source.ID, "sourceCwd": source.Cwd, "newCwd": source.Cwd, "sessionKind": "fork"}
	if target != nil {
		p["targetPromptIndex"] = *target
	}
	// A native targeted copy truncates the visible log but can keep a later
	// summary in chat_history after compaction. Only the native rewind path
	// rebuilds model context from the correct checkpoint. Run it on a new child.
	rebuildAt := -1
	if target != nil && *target+1 < len(view.promptStarts) {
		for _, line := range view.order {
			if view.lines[line].isCompaction {
				rebuildAt = *target + 1
				delete(p, "targetPromptIndex")
				break
			}
		}
	}
	cwd := source.Cwd
	// Keep the native ID allocator. A stale receipt for a previous fork
	// must never authorize a rewind of that fork.
	var existing []os.DirEntry
	if rebuildAt >= 0 {
		var err error
		existing, err = os.ReadDir(sessionsCwdDir(b.grokHome(), cwd))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	if err := b.acquireProcess(ctx); err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	raw, err := b.request(ctx, "_x.ai/session/fork", p, 60*time.Second)
	if err != nil {
		return nil, err
	}
	res, err := nativeResult(raw)
	if err != nil {
		return nil, err
	}
	id, _ := res["newSessionId"].(string)
	if !safeSessionID(id) || strings.TrimSpace(id) == "" || id == "." || id == source.ID || b.HasSession(id) ||
		res["parentSessionId"] != source.ID || res["newCwd"] != cwd {
		return nil, fmt.Errorf("%w，派生回执与源会话不匹配，请核对名册", protocol.ErrConflict)
	}
	if rebuildAt >= 0 {
		if slices.ContainsFunc(existing, func(entry os.DirEntry) bool { return strings.EqualFold(entry.Name(), id) }) {
			return nil, protocol.ErrConflict
		}
		if _, exists := b.nativeTargets.LoadOrStore(id, true); exists {
			return nil, protocol.ErrConflict
		}
		defer b.nativeTargets.Delete(id)
		if err := b.rebuildChild(ctx, source, id, cwd, rebuildAt); err != nil {
			res["warning"] = fmt.Sprintf("子会话 %s 已创建，压缩后的上下文恢复未完成，请从名册核对：%v", id, err)
		}
	}
	b.seedForkedSession(source.ID, id, cwd)
	b.broadcastRosterChange()
	return res, nil
}

func (b *Bridge) seedForkedSession(parentID, childID, cwd string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	src := b.sessions[parentID]
	if src == nil {
		return
	}
	child := b.sessions[childID]
	if child == nil {
		perm := src.permissionMode
		if perm == "" {
			perm = src.restorePermission
		}
		if perm == "" {
			perm = b.permMode
		}
		b.sessions[childID] = &SessionState{
			SessionID:         childID,
			Cwd:               cwd,
			Title:             src.Title,
			CreatedAt:         time.Now().UnixMilli(),
			unloaded:          true,
			models:            cloneAny(src.models),
			modes:             src.modesSnapshot(),
			configOpts:        cloneAny(src.configOpts),
			permissionMode:    perm,
			restorePermission: perm,
		}
		return
	}
	if child.models == nil {
		child.models = cloneAny(src.models)
	}
	if child.modes == nil {
		child.modes = src.modesSnapshot()
	}
	if child.configOpts == nil {
		child.configOpts = cloneAny(src.configOpts)
	}
	if child.permissionMode == "" {
		child.permissionMode = src.permissionMode
	}
}

func (b *Bridge) ResumeWorktree(ctx context.Context, req capri.WorktreeResumeRequest) (map[string]any, error) {
	source, release, err := b.reserveHistory(req.SessionID, req.SourceCwd)
	if err != nil {
		return nil, err
	}
	defer release()
	if err := b.checkHistorySource(source); err != nil {
		return nil, err
	}
	params := map[string]any{"sessionId": source.ID, "sourceCwd": source.Cwd}
	if req.CopyMode != "" {
		params["copyMode"] = req.CopyMode
	}
	if req.WorktreeType != "" {
		params["worktreeType"] = req.WorktreeType
	}
	if req.RestoreCode != nil {
		params["restoreCode"] = *req.RestoreCode
	}
	if req.GitRef != "" {
		params["gitRef"] = req.GitRef
	}
	if err := b.acquireProcess(ctx); err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	raw, err := b.request(ctx, "_x.ai/git/worktree/resume_session", params, 90*time.Second)
	if err != nil {
		return nil, err
	}
	res, err := nativeResult(raw)
	if err != nil {
		return nil, err
	}
	id, _ := pick([]map[string]any{res}, "sessionId", "session_id").(string)
	if !safeSessionID(id) || strings.TrimSpace(id) == "" || id == "." || id == source.ID || b.HasSession(id) {
		return nil, fmt.Errorf("%w，工作树派生结果未知，请核对工作树和名册", protocol.ErrConflict)
	}
	path, _ := pick([]map[string]any{res}, "worktreePath", "worktree_path").(string)
	cwd, _ := pick([]map[string]any{res}, "effectiveCwd", "effective_cwd").(string)
	if cwd == "" {
		cwd = path
	}
	res["sessionId"], res["effectiveCwd"], res["worktreePath"] = id, cwd, path
	root, rootErr := filepath.EvalSymlinks(path)
	destination, destErr := filepath.EvalSymlinks(cwd)
	original, sourceErr := filepath.EvalSymlinks(source.Cwd)
	rel, err := filepath.Rel(root, destination)
	parent := pick([]map[string]any{res}, "parentSessionId", "parent_session_id")
	if rootErr != nil || destErr != nil || sourceErr != nil || !filepath.IsAbs(root) || !filepath.IsAbs(destination) ||
		destination == original || root == original || err != nil || !filepath.IsLocal(rel) || parent != source.ID {
		res["warning"] = "工作树已派生，目录或父会话未能核实，请核对工作树和名册"
	}
	b.seedForkedSession(source.ID, id, cwd)
	b.broadcastRosterChange()
	return res, nil
}

// Use the agent directly. Bridge.ResumeSession changes the active attachment
// and last-session pointer, which must continue to identify the source.
func (b *Bridge) rebuildChild(ctx context.Context, source protocol.HistorySource, id, cwd string, keep int) (err error) {
	if b.HasSession(id) || id == source.ID {
		return protocol.ErrConflict
	}
	dir := filepath.Dir(sessionUpdatesFile(b.grokHome(), cwd, id))
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() {
		return protocol.ErrConflict
	}
	if err := checkHistoryFiles(dir); err != nil {
		return err
	}
	var summary struct {
		Parent string `json:"parent_session_id"`
		Kind   string `json:"session_kind"`
	}
	raw, err := readSessionFile(dir, "summary.json")
	if err != nil || json.Unmarshal(raw, &summary) != nil || summary.Parent != source.ID || summary.Kind != "fork" {
		return protocol.ErrConflict
	}
	origin := filepath.Dir(sessionUpdatesFile(b.grokHome(), source.Cwd, source.ID))
	for _, name := range []string{"updates.jsonl", "chat_history.jsonl"} {
		child, err := os.Lstat(filepath.Join(dir, name))
		parent, parentErr := os.Stat(filepath.Join(origin, name))
		if err != nil || parentErr != nil || !child.Mode().IsRegular() || os.SameFile(parent, child) {
			return protocol.ErrConflict
		}
	}
	params := map[string]any{kSessionID: id, "cwd": cwd, "mcpServers": []any{}, "additionalDirectories": []any{}}
	if _, err = b.request(ctx, "session/resume", params, 60*time.Second); err != nil {
		return err
	}
	defer func() {
		_, closeErr := b.request(context.WithoutCancel(ctx), "session/close", map[string]any{kSessionID: id}, 30*time.Second)
		err = errors.Join(err, closeErr)
	}()
	_, err = b.rewindRPC(ctx, id, keep, capri.ConversationOnly, true)
	return err
}
