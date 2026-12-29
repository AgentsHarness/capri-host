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
func (manager *Manager) historyOwner(ctx context.Context, id, runtimeID, cwd string, write bool) (protocol.Driver, protocol.HistorySource, func(), error) {
	var source protocol.HistorySource
	owner, err := manager.resolve(id)
	if err != nil {
		return nil, source, nil, err
	}
	state := owner.state()
	if state == nil || runtimeID != "" && runtimeID != state.RuntimeID || cwd != "" && !protocol.SameWorkspace(cwd, state.Cwd) {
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
	if write {
		if !current.op.TryLock() {
			return nil, source, nil, protocol.ErrBusy
		}
	} else {
		// Catalog reads often race the model and mode probes on session switch.
		// Serialize those reads instead of reporting a running turn to the user.
		if err := current.op.LockContext(ctx); err != nil {
			return nil, source, nil, err
		}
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
	return driver, current.record.source(0), current.endOp, nil
}

// RPC branches operate on the actual attached thread. historyOwner holds op
// while an evicted source is resumed and until the native operation finishes.
func (manager *Manager) openBranchSource(ctx context.Context, source protocol.HistorySource) (Record, error) {
	current, found := manager.lookup(source.ID)
	if !found || source.NativeID == "" {
		return Record{}, protocol.ErrNotFound
	}
	err := current.open(ctx)
	if err != nil && !errors.Is(err, protocol.ErrSessionInUse) {
		return Record{}, err
	}
	current.mu.Lock()
	defer current.mu.Unlock()
	if current.closed || current.record.source(0) != source {
		return Record{}, protocol.ErrConflict
	}
	if err != nil {
		return current.record, err
	}
	if current.peer == nil {
		return Record{}, protocol.ErrConflict
	}
	record := current.record
	if modes, ok := current.peer.(protocol.ModeOverrides); ok {
		overrides := modes.ModeOverrides()
		record.Permission, record.Plan = overrides.Permission, overrides.Plan
	}
	return record, nil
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
	driver, source, release, err := manager.historyOwner(ctx, req.SessionID, req.RuntimeID, req.Cwd, write)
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
	var parent Record
	archive, hasArchive := driver.(protocol.SessionArchive)
	if hasArchive {
		parent, err = manager.openBranchSource(deadline, source)
		// A whole-chat clone can use the durable snapshot while another
		// client owns the writer. Point selection still needs a live peer.
		if err != nil {
			if req.Action != capri.BranchActionClone || !errors.Is(err, protocol.ErrSessionInUse) {
				return empty, err
			}
			// Locally created chats can have a different public ID. Address
			// the detached snapshot by its canonical archive identity.
			source.ID = archive.ArchiveID(source.NativeID)
		}
	}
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
	if !strings.HasPrefix(child.ID, info.ID+"_") || filepath.Base(child.ID) != child.ID || strings.ContainsAny(child.ID, `/\`) {
		return empty, protocol.ErrConflict
	}
	if hasArchive {
		if archive.ArchiveID(child.NativeID) != child.ID {
			return empty, protocol.ErrConflict
		}
		return manager.registerArchiveBranch(parent, child, data, fork)
	}
	return manager.registerFileBranch(driver, source, child, data)
}

func (manager *Manager) registerFileBranch(driver protocol.Driver, source protocol.HistorySource, child *protocol.DiscoveredSession, data capri.BranchResult) (capri.BranchResult, error) {
	var empty capri.BranchResult
	info := driver.Info()
	if child.File == source.File || !filepath.IsAbs(child.File) || child.Limit <= 0 {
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
	return manager.registerBranch(branch, data)
}

func (manager *Manager) registerArchiveBranch(parent Record, child *protocol.DiscoveredSession, data capri.BranchResult, fork bool) (capri.BranchResult, error) {
	if child.File != "" || child.Limit != 0 || child.NativeID == "" || child.NativeID == parent.NativeID {
		return capri.BranchResult{}, protocol.ErrConflict
	}
	created := child.Created
	if created <= 0 {
		created = time.Now().UnixMilli()
	}
	record := Record{
		ID: child.ID, NativeID: child.NativeID, Runtime: parent.Runtime, Cwd: child.Cwd,
		Created: created, Updated: max(created, child.Updated), Title: child.Title, NativeReplay: true, Persisted: true,
		WorkspaceRoots: parent.WorkspaceRoots,
		Model:          parent.Model, Effort: parent.Effort, Fast: parent.Fast, API: parent.API, Permission: parent.Permission, Plan: parent.Plan,
	}
	if record.Title == "" {
		record.Title = parent.Title
	}
	if parent.Context != nil {
		// A shorter prefix has its own usage. The capacity belongs to the model.
		window := *parent.Context
		if fork {
			window.Used = nil
		}
		record.Context = &window
	}
	return manager.registerBranch(manager.newSession(record), data)
}

func (manager *Manager) registerBranch(branch *session, data capri.BranchResult) (capri.BranchResult, error) {
	var empty capri.BranchResult
	child := branch.record
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if manager.closed || manager.storeClaims(child.ID) {
		return empty, fmt.Errorf("%w，无法登记子会话 %s，请核对名册和 %s", protocol.ErrConflict, child.ID, child.File)
	}
	if existing := manager.sessions[child.ID]; existing != nil {
		// An archive refresh can see a durable child before the fork reply.
		// Reuse only that exact native session, preserving any later edits.
		existing.mu.Lock()
		defer existing.mu.Unlock()
		if !child.NativeReplay || !existing.record.NativeReplay || existing.closed || existing.record.Runtime != child.Runtime ||
			existing.record.NativeID != child.NativeID || existing.record.Cwd != child.Cwd {
			return empty, protocol.ErrConflict
		}
		if existing.generation == 0 {
			existing.record.Model, existing.record.Effort, existing.record.API = child.Model, child.Effort, child.API
			existing.record.WorkspaceRoots = child.WorkspaceRoots
			existing.record.Fast = child.Fast
			existing.record.Permission, existing.record.Plan = child.Permission, child.Plan
			existing.record.Context = child.Context
			if err := existing.saveLocked(); err != nil {
				data.Warning = fmt.Sprintf("已创建原生分支，保存子会话设置失败：%v", err)
				data.CanReopen = true
			}
		}
		return data, nil
	}
	for _, suffix := range []string{".hidden", ".json", ".jsonl"} {
		if _, err := os.Lstat(branch.path(suffix)); err == nil {
			return empty, fmt.Errorf("%w，子会话 %s 的索引已存在，请核对 %s", protocol.ErrConflict, child.ID, child.File)
		} else if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOTDIR) {
			return empty, fmt.Errorf("子会话 %s 已创建，检查索引失败，请核对 %s：%w", child.ID, child.File, err)
		}
	}
	// The independent native history is durable. Keep the validated row
	// usable and let a subsequent save repair the index without forking again.
	branch.indexPending = true
	if err := branch.save(); err != nil {
		location := child.File
		if child.NativeReplay {
			location = child.NativeID
		}
		data.Warning = fmt.Sprintf("子会话已创建，索引写入失败。可从原生会话 %s 恢复：%v", location, err)
		data.CanReopen = true
	}
	manager.sessions[child.ID] = branch
	branch.changed()
	return data, nil
}

func (manager *Manager) Rewind(ctx context.Context, req capri.RewindRequest) (capri.RewindResult, error) {
	var empty capri.RewindResult
	driver, source, release, err := manager.historyOwner(ctx, req.SessionID, req.RuntimeID, req.Cwd, req.Action != capri.RewindActionList)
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
	_, archive := driver.(protocol.SessionArchive)
	if archive {
		if _, err := manager.openBranchSource(ctx, source); err != nil {
			return empty, err
		}
	}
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
		if archive {
			current.record.NativeReplay, current.record.Persisted = true, true
			current.record.Updated = time.Now().UnixMilli()
			current.archiveRevision++
			if err := current.saveLocked(); err != nil {
				result.Warning = fmt.Sprintf("原生会话已回退，更新本地索引失败：%v", err)
			}
		}
		current.mu.Unlock()
		current.publish(capri.Event{"type": "session_rewound", "targetPromptIndex": *result.TargetPromptIndex})
		current.changed()
	}
	return result, nil
}

func (manager *Manager) ResumeWorktree(ctx context.Context, req capri.WorktreeResumeRequest) (map[string]any, error) {
	driver, _, release, err := manager.historyOwner(ctx, req.SessionID, req.RuntimeID, req.SourceCwd, true)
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
