package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"os"
	"reflect"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// Each reader decodes its own envelopes: pagination and lite projection both
// mutate them. During a turn the native prefix is immutable; only events
// received from that turn's sink can extend it until settlement.
type archiveSnapshot struct {
	revision uint64
	rows     []byte
	index    replayIndex
	expires  time.Time
}

func verifiedTranscript(ctx context.Context, path, id string, native []byte) os.FileInfo {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
		return nil
	}
	file, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer file.Close()
	if opened, err := file.Stat(); err != nil || !os.SameFile(info, opened) {
		return nil
	}
	type event struct {
		Method string
		Params struct {
			SessionID string
			Update    map[string]any
		}
	}
	local := json.NewDecoder(file)
	source := json.NewDecoder(bytes.NewReader(native))
	local.UseNumber()
	source.UseNumber()
	complete := false
	for ctx.Err() == nil {
		var saved, replayed event
		err := local.Decode(&saved)
		if err == io.EOF && complete {
			return info
		}
		if err != nil || source.Decode(&replayed) != nil || saved.Method != "session/update" || replayed.Method != saved.Method ||
			saved.Params.SessionID != id || replayed.Params.SessionID != id {
			return nil
		}
		left, right := saved.Params.Update, replayed.Params.Update
		complete = left["sessionUpdate"] == "turn_completed"
		if complete {
			for _, key := range []string{"prompt_id", "elapsed_ms"} {
				delete(left, key)
				delete(right, key)
			}
		}
		if left["sessionUpdate"] == nil || !reflect.DeepEqual(left, right) {
			return nil
		}
	}
	return nil
}

// Drop expired transcripts even if a user never reopens those sessions.
// A turn or control operation can still be using the prefix for live replay.
func (manager *Manager) expireArchiveData(now time.Time) {
	for _, current := range manager.all() {
		if !current.mu.TryLock() {
			continue
		}
		cache := current.archiveData
		if cache != nil && !cache.expires.After(now) && current.active == nil &&
			current.manual == nil && current.compactAt.IsZero() && current.op.TryLock() {
			current.archiveData = nil
			current.op.Unlock()
		}
		current.mu.Unlock()
	}
}

// Return with mu held on success. Subscribe to a single in-flight read without
// holding the session lock over provider I/O. Discard stale reads after rewind,
// deletion or a newer external snapshot.
func (current *session) lockReplay(ctx context.Context) error {
	for {
		current.mu.Lock()
		record := current.record
		archive, ok := current.driver.(protocol.SessionArchive)
		if !ok && !record.NativeReplay {
			return nil
		}
		if current.closed {
			current.mu.Unlock()
			return missing
		}
		if record.NativeReplay && !record.Persisted {
			current.archiveData = &archiveSnapshot{revision: current.archiveRevision}
			return nil
		}
		cache := current.archiveData
		if cache != nil && cache.revision == current.archiveRevision && (current.active != nil || !current.compactAt.IsZero() || time.Now().Before(cache.expires)) {
			return nil
		}
		if pending := current.archiveRead; pending != nil {
			current.mu.Unlock()
			select {
			case <-pending:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if !ok {
			current.mu.Unlock()
			return unsupported
		}
		revision := current.archiveRevision
		path := current.path(".jsonl")
		current.archiveRead = make(chan struct{})
		current.mu.Unlock()
		deadline, cancel := context.WithTimeout(ctx, 30*time.Second)
		rows, err := archive.Replay(deadline, record.source(0))
		cancel()
		var data bytes.Buffer
		var index replayIndex
		if err == nil {
			encoder := json.NewEncoder(&data)
			for _, row := range rows {
				if err = ctx.Err(); err != nil {
					break
				}
				if err = encoder.Encode(row); err != nil {
					break
				}
				index.record(row, data.Len())
			}
		}
		var replica os.FileInfo
		if err == nil && !record.NativeReplay && len(rows) != 0 {
			replica = verifiedTranscript(ctx, path, record.ID, data.Bytes())
		}
		current.mu.Lock()
		close(current.archiveRead)
		current.archiveRead = nil
		if !record.NativeReplay && err == nil && len(rows) == 0 {
			err = missing
		}
		if err != nil {
			current.mu.Unlock()
			return err
		}
		if !current.closed && current.archiveRevision == revision {
			current.record.NativeReplay, current.record.Persisted = true, true
			if replica != nil {
				current.verifiedReplica = replica
				if current.op.TryLock() {
					if err := current.saveLocked(); err != nil {
						log.Printf("迁移会话索引失败 %v", err)
					}
					current.op.Unlock()
				}
			}
			current.archiveData = &archiveSnapshot{
				revision: revision,
				rows:     data.Bytes(),
				index:    index,
				expires:  time.Now().Add(15 * time.Second),
			}
			return nil
		}
		current.mu.Unlock()
	}
}

// The next queued prompt may start immediately while mu is held. Preserve
// the just-completed turn for that handoff, then reread the provider once idle
// to recover native branch anchors and any committed interjections.
func (current *session) settleArchiveLocked() {
	current.archiveRevision++
	if current.archiveData == nil {
		return
	}
	prefix := current.archiveData
	index := prefix.index
	index.extend(current.liveIndex, len(prefix.rows))
	current.archiveData = &archiveSnapshot{
		revision: current.archiveRevision,
		rows:     append(prefix.rows, current.liveUpdates.Bytes()...),
		index:    index,
	}
}

func (current *session) coldArchive() bool {
	current.mu.Lock()
	defer current.mu.Unlock()
	return current.record.NativeReplay && (current.archiveData == nil || current.archiveData.revision != current.archiveRevision || current.active == nil && time.Now().After(current.archiveData.expires))
}
