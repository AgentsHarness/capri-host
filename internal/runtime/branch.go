package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (current *session) refreshNativeSize() {
	if current.record.File != "" {
		if info, err := os.Stat(current.record.File); err == nil && info.Size() > 0 {
			current.record.Persisted = true
			current.record.StatsBytes = info.Size()
		}
	}
}

func setBranchCapabilities(driver protocol.Driver, available bool, caps map[string]bool) {
	_, branches := driver.(protocol.Brancher)
	for _, key := range []string{capri.Clone, capri.Fork, capri.BranchTree} {
		caps[key] = available && branches && caps[key]
	}
	caps[capri.ForkIncludesTurn] = caps[capri.Fork] && caps[capri.ForkIncludesTurn]
	caps[capri.ForkCommandClones] = caps[capri.Clone] && caps[capri.ForkCommandClones]
	_, rewind := driver.(protocol.Rewinder)
	for _, key := range []string{capri.RewindConversation, capri.RewindFiles, capri.RewindAll} {
		caps[key] = available && rewind && caps[key]
	}
	_, worktree := driver.(protocol.WorktreeResumer)
	caps[capri.WorktreeResume] = available && worktree && caps[capri.WorktreeResume]
}

// Resolve via the roster before interpreting capabilities. Managed operations
// hold op against prompt dispatch, compaction, deletion and peer replacement.
func (manager *Manager) historyOwner(id, runtimeID, cwd string, write bool) (protocol.Driver, protocol.HistorySource, func(), error) {
	var source protocol.HistorySource
	owner, err := manager.resolve(id)
	if err != nil {
		return nil, source, nil, err
	}
	state := owner.state()
	if state == nil || runtimeID != "" && runtimeID != state.RuntimeID || cwd != "" && cwd != state.Cwd {
		return nil, source, nil, missing
	}
	driver := owner.driver
	if driver == nil || !driver.Info().Available {
		return nil, source, nil, unsupported
	}
	if write && (state.Busy || state.Compacting || state.AwaitingInput) {
		return nil, source, nil, protocol.ErrBusy
	}
	current := owner.current
	if current == nil {
		return driver, protocol.HistorySource{ID: id, NativeID: id, Cwd: state.Cwd}, func() {}, nil
	}
	if !current.op.TryLock() {
		return nil, source, nil, protocol.ErrBusy
	}
	current.mu.Lock()
	defer current.mu.Unlock()
	if current.closed || current.record.Runtime != state.RuntimeID || current.record.Cwd != state.Cwd {
		current.op.Unlock()
		return nil, source, nil, missing
	}
	if write && (current.compactBusyLocked() || current.manual != nil || current.switching || current.replying > 0) {
		current.op.Unlock()
		return nil, source, nil, protocol.ErrBusy
	}
	if write && current.nativeHistory != nil && current.liveUpdates.Len() > 0 {
		current.op.Unlock()
		return nil, source, nil, protocol.ErrConflict
	}
	return driver, current.record.source(0), current.op.Unlock, nil
}

func (manager *Manager) Branch(ctx context.Context, req capri.BranchRequest) (capri.BranchResult, error) {
	var empty capri.BranchResult
	key := map[capri.BranchAction]string{
		capri.BranchActionList:  capri.Fork,
		capri.BranchActionTree:  capri.BranchTree,
		capri.BranchActionClone: capri.Clone,
		capri.BranchActionFork:  capri.Fork,
	}[req.Action]
	fork := req.Action == capri.BranchActionFork
	if key == "" || fork != (req.EntryID != "") || fork && strings.TrimSpace(req.EntryID) == "" {
		return empty, protocol.ErrInvalid
	}
	write := fork || req.Action == capri.BranchActionClone
	driver, source, release, err := manager.historyOwner(req.SessionID, req.RuntimeID, req.Cwd, write)
	if err != nil {
		return empty, err
	}
	defer release()
	brancher, ok := driver.(protocol.Brancher)
	info := driver.Info()
	if !ok || !info.Capabilities[key] {
		return empty, unsupported
	}
	deadline, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	result, err := brancher.Branch(deadline, source, req.Action, req.EntryID)
	if err != nil {
		return empty, err
	}
	if !write {
		if req.Action == capri.BranchActionTree && !info.Capabilities[capri.Fork] {
			for i := range result.Data.Tree {
				result.Data.Tree[i].Forkable = false
			}
		}
		return result.Data, nil
	}
	child := result.Session
	if child == nil || child.ID == "" || child.ID == source.ID || child.NativeID == "" || child.NativeID == source.NativeID || child.Cwd != source.Cwd {
		return empty, protocol.ErrConflict
	}
	data := capri.BranchResult{SessionID: child.ID, Cwd: child.Cwd, RuntimeID: info.ID, Warning: result.Data.Warning}
	if fork {
		data.IncludesTurn = new(info.Capabilities[capri.ForkIncludesTurn])
		if !*data.IncludesTurn {
			data.Text = result.Data.Text
			if data.Text == nil {
				data.Text = new("")
			}
			if *data.Text == "" && data.Warning == "" {
				data.Warning = "新会话已创建，未收到提问原文"
			}
		}
	}
	if _, store := driver.(protocol.SessionStore); store {
		if resolved, err := manager.owner(child.ID, true); err != nil || resolved.driver.Info().ID != info.ID {
			return empty, protocol.ErrConflict
		}
		return data, nil
	}
	if !strings.HasPrefix(child.ID, info.ID+"_") || filepath.Base(child.ID) != child.ID || strings.ContainsAny(child.ID, `/\`) || child.File == source.File || !filepath.IsAbs(child.File) || child.Limit <= 0 {
		return empty, protocol.ErrConflict
	}
	stat, err := os.Lstat(child.File)
	if err != nil || !stat.Mode().IsRegular() || stat.Size() != child.Limit {
		return empty, protocol.ErrConflict
	}
	if parent, err := os.Stat(source.File); err == nil && os.SameFile(stat, parent) {
		return empty, protocol.ErrConflict
	}
	if metadata, ok := driver.(protocol.NativeMetadata); ok {
		found, err := metadata.Describe(child.HistorySource)
		if err != nil || found.ID != child.ID || found.NativeID != child.NativeID || found.File != child.File {
			return empty, fmt.Errorf("%w，子会话 %s 的原生归属无法核实，请检查 %s", protocol.ErrConflict, child.ID, child.File)
		}
		child.Title = found.Title
	} else if child.Title == "" {
		if parent := manager.SessionStateOf(source.ID); parent != nil {
			child.Title = parent.Title
		}
	}
	now := time.Now().UnixMilli()
	branch := manager.newSession(Record{ID: child.ID, NativeID: child.NativeID, File: child.File, Runtime: info.ID, Cwd: child.Cwd, Persisted: true, StatsBytes: child.Limit, Title: child.Title, Created: now, Updated: now})
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if manager.closed || manager.sessions[child.ID] != nil || manager.storeClaims(child.ID) {
		return empty, fmt.Errorf("%w，无法登记子会话 %s，请核对名册和 %s", protocol.ErrConflict, child.ID, child.File)
	}
	for _, suffix := range []string{".hidden", ".json", ".jsonl"} {
		if _, err := os.Lstat(branch.path(suffix)); err == nil {
			return empty, fmt.Errorf("%w，子会话 %s 的索引已存在，请核对 %s", protocol.ErrConflict, child.ID, child.File)
		} else if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOTDIR) {
			return empty, fmt.Errorf("子会话 %s 已创建，检查索引失败，请核对 %s：%w", child.ID, child.File, err)
		}
	}
	// The independent native file is already durable. Keep the validated row
	// usable and let a subsequent save repair the index without forking again.
	branch.indexPending = true
	if err := branch.save(); err != nil {
		data.Warning = fmt.Sprintf("子会话已创建，索引写入失败。可从原生文件 %s 恢复：%v", child.File, err)
		data.CanReopen = true
	}
	manager.sessions[child.ID] = branch
	branch.changed()
	return data, nil
}

func (manager *Manager) Rewind(ctx context.Context, req capri.RewindRequest) (capri.RewindResult, error) {
	var empty capri.RewindResult
	driver, source, release, err := manager.historyOwner(req.SessionID, req.RuntimeID, req.Cwd, true)
	if err != nil {
		return empty, err
	}
	defer release()
	caps := driver.Info().Capabilities
	controller, ok := driver.(protocol.Rewinder)
	if !ok || !(caps[capri.RewindConversation] || caps[capri.RewindFiles] || caps[capri.RewindAll]) {
		return empty, unsupported
	}
	if req.Action != capri.RewindActionList {
		key := map[string]string{capri.ConversationOnly: capri.RewindConversation, capri.FilesOnly: capri.RewindFiles, capri.ConversationAndFiles: capri.RewindAll}[req.Mode]
		if key == "" {
			return empty, protocol.ErrInvalid
		}
		if !caps[key] {
			return empty, unsupported
		}
	}
	req.Cwd = source.Cwd
	result, err := controller.Rewind(ctx, req)
	if err != nil || req.Action != capri.RewindActionExecute {
		return result, err
	}
	if result.Mode != req.Mode || result.TargetPromptIndex == nil || *result.TargetPromptIndex < 0 {
		return empty, protocol.ErrConflict
	}
	if current, ok := manager.lookup(req.SessionID); ok && req.Mode != capri.FilesOnly {
		current.stop()
		current.mu.Lock()
		current.record.Context = nil
		current.record.StatsBytes = 0
		current.mu.Unlock()
		current.publish(capri.Event{"type": "session_rewound", "targetPromptIndex": *result.TargetPromptIndex})
		current.changed()
	}
	return result, nil
}

func (manager *Manager) ResumeWorktree(ctx context.Context, req capri.WorktreeResumeRequest) (map[string]any, error) {
	driver, _, release, err := manager.historyOwner(req.SessionID, req.RuntimeID, req.SourceCwd, true)
	if err != nil {
		return nil, err
	}
	defer release()
	controller, ok := driver.(protocol.WorktreeResumer)
	if !ok || !driver.Info().Capabilities[capri.WorktreeResume] {
		return nil, unsupported
	}
	return controller.ResumeWorktree(ctx, req)
}
