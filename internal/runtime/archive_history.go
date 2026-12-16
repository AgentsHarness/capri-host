package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// Each reader decodes its own envelopes: pagination and lite projection both
// mutate them. During a turn the native prefix is immutable; only events
// received from that turn's sink can extend it until settlement.
type archiveSnapshot struct {
	revision uint64
	rows     []byte
	expires  time.Time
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
		if !record.NativeReplay {
			return nil
		}
		if current.closed {
			current.mu.Unlock()
			return missing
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
		archive, ok := current.driver.(protocol.SessionArchive)
		if !ok {
			current.mu.Unlock()
			return unsupported
		}
		revision := current.archiveRevision
		current.archiveRead = make(chan struct{})
		current.mu.Unlock()
		deadline, cancel := context.WithTimeout(ctx, 30*time.Second)
		rows, err := archive.Replay(deadline, record.source(0))
		cancel()
		var data bytes.Buffer
		if err == nil {
			encoder := json.NewEncoder(&data)
			for _, row := range rows {
				if err = encoder.Encode(row); err != nil {
					break
				}
			}
		}
		current.mu.Lock()
		close(current.archiveRead)
		current.archiveRead = nil
		if err != nil {
			current.mu.Unlock()
			return err
		}
		if !current.closed && current.archiveRevision == revision {
			current.archiveData = &archiveSnapshot{revision: revision, rows: data.Bytes(), expires: time.Now().Add(15 * time.Second)}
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
	current.archiveData = &archiveSnapshot{revision: current.archiveRevision, rows: append(current.archiveData.rows, current.liveUpdates.Bytes()...)}
}

func (current *session) coldArchive() bool {
	current.mu.Lock()
	defer current.mu.Unlock()
	return current.record.NativeReplay && (current.archiveData == nil || current.archiveData.revision != current.archiveRevision || current.active == nil && time.Now().After(current.archiveData.expires))
}
