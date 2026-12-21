package runtime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/timeline"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func readRecord(path string) (Record, error) {
	var record Record
	raw, err := os.ReadFile(path)
	if err == nil {
		err = json.Unmarshal(raw, &record)
	}
	return record, err
}

func (current *session) path(suffix string) string {
	return filepath.Join(current.manager.dir, current.record.ID+suffix)
}

// Called under op. An idle RPC peer still has the old branch in memory
// after a terminal continues the file. Reopen it before the next write.
func (current *session) refreshIdleHistory() error {
	current.mu.Lock()
	stale := current.archiveStale && current.idleLocked()
	if stale || current.peer == nil {
		current.archiveStale = false
	}
	current.mu.Unlock()
	if stale {
		current.stop()
	}
	metadata, ok := current.nativeHistory.(protocol.NativeMetadata)
	if !ok {
		return nil
	}
	current.mu.Lock()
	record := current.record
	idle := !current.closed && current.active == nil && len(current.pending) == 0 && current.compactAt.IsZero()
	current.mu.Unlock()
	if !idle || record.File == "" {
		return nil
	}
	info, err := os.Stat(record.File)
	if errors.Is(err, os.ErrNotExist) && !record.Persisted {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Size() == record.StatsBytes {
		return nil
	}
	source, err := metadata.Describe(record.source(0))
	if err != nil {
		return err
	}
	current.stop()
	current.mu.Lock()
	current.record.applyNative(source.Title, source.Updated, source.Limit)
	current.mu.Unlock()
	return nil
}

func (current *session) save() error {
	current.mu.Lock()
	defer current.mu.Unlock()
	return current.saveLocked()
}

func (current *session) saveLocked() error {
	dir := current.manager.dir
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	file, err := os.CreateTemp(dir, ".session-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	record := current.record
	if (current.nativeHistory != nil || record.NativeReplay) && record.Persisted {
		// Native titles can contain the first prompt. Only an explicitly
		// named draft needs a title before the provider creates its file.
		record.Title = ""
	}
	err = json.NewEncoder(file).Encode(record)
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if current.indexPending {
		// A repaired directory may contain a conflicting index. Publish the
		// initial row exclusively, just as on the original create path.
		if err := os.Link(file.Name(), current.path(".json")); err != nil {
			return err
		}
		current.indexPending = false
		return nil
	}
	if err := os.Rename(file.Name(), current.path(".json")); err != nil {
		return err
	}
	if verified := current.verifiedReplica; verified != nil {
		current.verifiedReplica = nil
		path := current.path(".jsonl")
		info, err := os.Lstat(path)
		if err == nil && os.SameFile(verified, info) && verified.Size() == info.Size() && verified.ModTime().Equal(info.ModTime()) {
			if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
				log.Printf("清理旧会话副本失败 %v", err)
			}
		}
	}
	return nil
}

func (current *session) envelope(update map[string]any, stamp int64) map[string]any {
	meta := map[string]any{"agentTimestampMs": stamp, "turnStartMs": current.started, "streamStartMs": current.started}
	if update["sessionUpdate"] == "agent_thought_chunk" {
		current.streamThought.Attach(meta)
	}
	if update["sessionUpdate"] == "user_message_chunk" {
		if mode := current.restoredModeLocked(); mode != nil {
			meta["permission"] = mode.Permission
		}
	}
	if current.active != nil {
		meta["promptId"] = current.active.ID
	}
	return map[string]any{"timestamp": stamp, "method": "session/update", "params": map[string]any{"sessionId": current.record.ID, "update": update, "_meta": meta}}
}

func (current *session) appendUpdate(update map[string]any, stamp int64) {
	if _, archive := current.driver.(protocol.SessionArchive); current.nativeHistory != nil || archive || current.record.NativeReplay {
		if current.active != nil || !current.compactAt.IsZero() || current.manual != nil {
			if err := json.NewEncoder(&current.liveUpdates).Encode(current.envelope(update, stamp)); err != nil {
				log.Printf("缓存实时会话事件失败 %v", err)
			}
		}
		return
	}
	file, err := os.OpenFile(current.path(".jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err == nil {
		err = json.NewEncoder(file).Encode(current.envelope(update, stamp))
		file.Close()
	}
	if err != nil {
		log.Printf("写入会话历史失败 %v", err)
	}
}

// Pi appends to its file while also delivering RPC events. Pin the prefix
// before dispatch so a reconnect sees each in-flight event exactly once.
func (current *session) beginReplay() {
	if current.nativeHistory != nil {
		current.refreshNativeSize()
		current.liveBase = current.record.StatsBytes
	}
}

func (current *session) endReplay() {
	if current.record.NativeReplay && current.liveUpdates.Len() != 0 {
		current.settleArchiveLocked()
	}
	// A new Pi session can contain shell commands before the first user
	// message creates its file. Keep those available for the peer's lifetime.
	if current.record.Persisted || current.peer == nil {
		current.liveUpdates = bytes.Buffer{}
	}
	current.liveBase = 0
}

func (current *session) streamUpdate() map[string]any {
	kind := "agent_message_chunk"
	if current.streamType == protocol.Thought {
		kind = "agent_thought_chunk"
	}
	return map[string]any{"sessionUpdate": kind, "content": map[string]any{"type": "text", "text": current.stream.String()}}
}

func (current *session) flush() {
	// A usage or tool update can flush the text before item/completed.
	// Preserve the matching timing-only update in that case.
	if current.stream.Len() == 0 && current.streamThought.EndMs == 0 {
		return
	}
	current.appendUpdate(current.streamUpdate(), current.streamAt)
	current.stream.Reset()
	current.streamThought = protocol.ThoughtSpan{}
}

func (current *session) history(ctx context.Context) ([]map[string]any, error) {
	if err := current.lockReplay(ctx); err != nil {
		current.mu.Lock()
		if current.record.NativeReplay || current.closed || ctx.Err() != nil {
			current.mu.Unlock()
			return nil, err
		}
	}
	record := current.record
	var pending map[string]any
	if current.stream.Len() > 0 {
		pending = current.envelope(current.streamUpdate(), current.streamAt)
	}
	var tail io.Reader
	var limit int64
	if record.NativeReplay {
		tail = io.MultiReader(bytes.NewReader(current.archiveData.rows), bytes.NewReader(current.liveUpdates.Bytes()))
	} else if current.nativeHistory != nil {
		limit = current.liveBase
		if current.active == nil && current.compactAt.IsZero() && record.File != "" {
			info, err := os.Stat(record.File)
			if err == nil {
				limit = info.Size()
			} else if record.Persisted || !errors.Is(err, os.ErrNotExist) {
				current.mu.Unlock()
				return nil, err
			}
		}
		// Append-only until replaced at settlement. Decode a request-local
		// copy because paging and lite projection mutate the envelopes.
		if current.liveUpdates.Len() > 0 {
			tail = bytes.NewReader(current.liveUpdates.Bytes())
		}
	} else {
		file, err := os.Open(current.path(".jsonl"))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			current.mu.Unlock()
			return nil, err
		}
		if file != nil {
			defer file.Close()
			info, err := file.Stat()
			if err != nil {
				current.mu.Unlock()
				return nil, err
			}
			tail = io.LimitReader(file, info.Size())
		}
	}
	current.mu.Unlock()
	var rows []map[string]any
	if limit > 0 {
		var err error
		rows, err = current.nativeHistory.History(ctx, record.source(limit))
		if err != nil {
			return nil, err
		}
	}
	if tail != nil {
		scanner := bufio.NewScanner(tail)
		scanner.Buffer(make([]byte, 65536), 64<<20)
		for scanner.Scan() {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			var row map[string]any
			if json.Unmarshal(scanner.Bytes(), &row) == nil && row != nil {
				rows = append(rows, row)
			}
		}
		if err := scanner.Err(); err != nil {
			return nil, err
		}
	}
	if pending != nil {
		rows = append(rows, pending)
	}
	if !record.NativeReplay && current.nativeHistory == nil && len(rows) > 0 {
		if provider, ok := current.driver.(protocol.HistorySupplement); ok {
			rows = provider.SupplementHistory(ctx, record.source(0), rows)
		}
	}
	return rows, nil
}

func pageOf(rows []map[string]any, opts capri.SessionUpdatesOpts) capri.UpdatesPage {
	total := len(rows)
	page := capri.UpdatesPage{TotalCount: total, Updates: []any{}}
	lastPrompt := ""
	for index, row := range rows {
		params, _ := row["params"].(map[string]any)
		update, _ := params["update"].(map[string]any)
		chunkMeta, _ := update["_meta"].(map[string]any)
		if update["sessionUpdate"] != "user_message_chunk" || chunkMeta["isInterjection"] == true {
			continue
		}
		meta, _ := params["_meta"].(map[string]any)
		id, _ := meta["promptId"].(string)
		block, _ := update["content"].(map[string]any)
		text, _ := block["text"].(string)
		snippet := []rune(strings.TrimSpace(text))
		preview := string(snippet[:min(len(snippet), 120)])
		if id != "" && lastPrompt == id {
			if preview != "" {
				page.PromptPreviews[len(page.PromptPreviews)-1] = preview
			}
			continue
		}
		lastPrompt = id
		page.PromptStarts = append(page.PromptStarts, index)
		page.PromptPreviews = append(page.PromptPreviews, preview)
	}
	start, end := 0, total
	if opts.TurnIndex != nil {
		count := min(*opts.TurnIndex, len(page.PromptStarts))
		if count <= 0 {
			start = total
		} else {
			start = page.PromptStarts[len(page.PromptStarts)-count]
		}
	} else {
		if opts.Offset != nil {
			offset := *opts.Offset
			if offset < 0 {
				offset += int64(total)
			}
			start = int(max(int64(0), min(offset, int64(total))))
		}
		if opts.Limit != nil {
			end = start + min(total-start, max(0, *opts.Limit))
		}
	}
	page.HasMore = end < total
	if opts.Detail == capri.DetailMeta {
		page.Projected = capri.DetailMeta
	} else {
		for index := start; index < end; index++ {
			rows[index]["msgSeq"] = index
			page.Updates = append(page.Updates, rows[index])
		}
	}
	return page
}

func (manager *Manager) SessionUpdates(ctx context.Context, id, cwd string, options ...capri.SessionUpdatesOpts) (capri.UpdatesPage, error) {
	manager.discoverArchiveID(ctx, id)
	owner, err := manager.owner(id, true)
	if err != nil {
		return capri.UpdatesPage{}, err
	}
	if state := owner.state(); state != nil && cwd != "" && state.Cwd != "" && filepath.Clean(cwd) != filepath.Clean(state.Cwd) {
		return capri.UpdatesPage{}, missing
	}
	return owner.records.SessionUpdates(ctx, id, cwd, options...)
}

func (current *session) SessionUpdates(ctx context.Context, _, _ string, options ...capri.SessionUpdatesOpts) (capri.UpdatesPage, error) {
	var opts capri.SessionUpdatesOpts
	if len(options) > 0 {
		opts = options[0]
	}
	if opts.Stream {
		return capri.UpdatesPage{}, unsupported
	}
	rows, err := current.history(ctx)
	if err != nil {
		return capri.UpdatesPage{}, err
	}
	page := pageOf(rows, opts)
	timeline.ApplyUpdatesDetail(&page, opts)
	return page, nil
}

func (manager *Manager) RenameSession(ctx context.Context, id, title string) (map[string]any, error) {
	owner, err := manager.owner(id, true)
	if err != nil {
		return nil, err
	}
	return owner.records.RenameSession(ctx, id, title)
}

func (current *session) RenameSession(ctx context.Context, _, title string) (map[string]any, error) {
	if err := current.op.LockContext(ctx); err != nil {
		return nil, err
	}
	defer current.endOp()
	renamer, native := current.driver.(protocol.NativeRenamer)
	if native {
		deadline, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		if err := current.open(deadline); err != nil {
			return nil, err
		}
		current.mu.Lock()
		peer := current.peer
		current.mu.Unlock()
		var err error
		title, err = renamer.Rename(deadline, peer, title)
		if err != nil {
			return nil, err
		}
	}
	current.mu.Lock()
	defer current.mu.Unlock()
	if current.closed {
		return nil, missing
	}
	previous := current.record
	if native {
		current.refreshNativeSize()
	}
	current.record.Title = title
	current.record.Updated = time.Now().UnixMilli()
	if err := current.saveLocked(); err != nil {
		current.record = previous
		return nil, err
	}
	current.changed()
	return map[string]any{"title": title}, nil
}

func (manager *Manager) SessionDelete(ctx context.Context, id string) (map[string]any, error) {
	owner, err := manager.owner(id, true)
	if err != nil {
		return nil, err
	}
	return owner.records.SessionDelete(ctx, id)
}

func (current *session) SessionDelete(ctx context.Context, id string) (map[string]any, error) {
	manager := current.manager
	if state, _, _ := current.snapshot(); state.Compacting {
		return nil, protocol.ErrBusy
	}
	if err := current.op.LockContext(ctx); err != nil {
		return nil, err
	}
	defer current.op.Unlock()
	current.mu.Lock()
	if current.active != nil || !current.compactAt.IsZero() || len(current.pending) > 0 {
		current.mu.Unlock()
		return nil, protocol.ErrBusy
	}
	hiddenID := ""
	if current.nativeHistory != nil && current.record.Persisted {
		hiddenID = id
	}
	if archive, ok := current.driver.(protocol.SessionArchive); ok && current.record.NativeID != "" {
		hiddenID = archive.ArchiveID(current.record.NativeID)
	}
	if hiddenID != "" {
		if err := os.MkdirAll(manager.dir, 0700); err != nil {
			current.mu.Unlock()
			return nil, err
		}
		if err := os.WriteFile(filepath.Join(manager.dir, hiddenID+".hidden"), nil, 0600); err != nil {
			current.mu.Unlock()
			return nil, err
		}
	}
	if err := os.Remove(current.path(".json")); err != nil && !errors.Is(err, os.ErrNotExist) {
		current.mu.Unlock()
		return nil, err
	}
	current.closed = true
	history := current.path(".jsonl")
	current.mu.Unlock()
	current.stop()
	manager.mu.Lock()
	delete(manager.sessions, id)
	manager.mu.Unlock()
	current.changed()
	if err := os.Remove(history); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return map[string]any{}, nil
}
