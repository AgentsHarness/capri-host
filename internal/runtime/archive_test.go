package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type archiveFixture struct {
	testDriver
	items     []protocol.DiscoveredSession
	failure   error
	scans     atomic.Int32
	reads     atomic.Int32
	replayErr error
	rows      []map[string]any
}

func (d *archiveFixture) ArchiveID(id string) string {
	digest := sha256.Sum256([]byte(id))
	return d.kind + "_" + hex.EncodeToString(digest[:16])
}
func (d *archiveFixture) CloseArchive() {}
func (d *archiveFixture) ArchiveSessions(context.Context) ([]protocol.DiscoveredSession, error) {
	d.scans.Add(1)
	return slices.Clone(d.items), d.failure
}
func (d *archiveFixture) row(id, cwd, title string) protocol.DiscoveredSession {
	return protocol.DiscoveredSession{HistorySource: protocol.HistorySource{ID: d.ArchiveID(id), NativeID: id, Cwd: cwd}, Title: title, Created: 1, Updated: 2}
}
func (d *archiveFixture) Replay(_ context.Context, source protocol.HistorySource) ([]map[string]any, error) {
	d.reads.Add(1)
	if d.replayErr != nil {
		return nil, d.replayErr
	}
	if d.rows != nil {
		return d.rows, nil
	}
	return []map[string]any{{"method": "session/update", "params": map[string]any{"sessionId": source.ID, "_meta": map[string]any{"promptId": "old"}, "update": map[string]any{"sessionUpdate": "user_message_chunk", "content": map[string]any{"type": "text", "text": "older"}}}}}, nil
}

func TestArchiveHostCreatedSession(t *testing.T) {
	for _, kind := range []string{"codex", "dsh"} {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			driver := &archiveFixture{testDriver: testDriver{kind: kind}}
			host := newTestManager(dir, driver)
			id := createForTest(t, host, kind, dir)
			host.Shutdown()
			host = newTestManager(dir, driver)
			host.mergeArchive(kind, driver, nil, time.Now().UnixMilli()+1)
			page, err := host.SessionUpdates(t.Context(), id, dir)
			if err != nil || len(page.Updates) != 0 || driver.reads.Load() != 0 {
				t.Fatal("draft required native storage", page, err)
			}
			sendForTest(t, host, id, "private input")
			peer := driver.get(id)
			peer.emit(protocol.Event{Type: protocol.Text, Text: "streaming"})
			page, err = host.SessionUpdates(t.Context(), id, dir)
			if err != nil || !slices.Equal(page.PromptPreviews, []string{"private input"}) || len(page.Updates) != 2 || driver.reads.Load() != 0 {
				t.Fatal("first turn was not pinned", page, err)
			}
			peer.emit(protocol.Event{Type: protocol.Done})
			record, err := readRecord(filepath.Join(host.dir, id+".json"))
			if err != nil || !record.NativeReplay || !record.Persisted || record.Title != "" {
				t.Fatal(record, err)
			}
			if _, err := os.Stat(filepath.Join(host.dir, id+".jsonl")); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("duplicated the native transcript", err)
			}
			host.Shutdown()
			restored := newTestManager(dir, driver)
			defer restored.Shutdown()
			page, err = restored.SessionUpdates(t.Context(), id, dir)
			if err != nil || !slices.Equal(page.PromptPreviews, []string{"older"}) || driver.reads.Load() != 1 {
				t.Fatal("restart did not replay native history", page, err)
			}
		})
	}
}

func TestArchivePagingAcrossLiveAndSettledTurns(t *testing.T) {
	for _, kind := range []string{"codex", "dsh"} {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			driver := &archiveFixture{testDriver: testDriver{kind: kind}}
			item := driver.row("thread", dir, "title")
			driver.items = []protocol.DiscoveredSession{item}
			host := newTestManager(dir, driver)
			defer host.Shutdown()
			host.mergeArchive(kind, driver, driver.items, 0)
			sendForTest(t, host, item.ID, "next")
			peer := driver.get(item.ID)
			peer.emit(protocol.Event{Type: protocol.Text, Text: "partial"})
			current, _ := host.lookup(item.ID)
			// Poison a row outside the requested window. A full decode would
			// fail or silently shift the indices of the live events.
			current.mu.Lock()
			current.archiveData.rows[0] = '!'
			current.mu.Unlock()
			page, err := host.SessionUpdates(t.Context(), item.ID, dir, capri.SessionUpdatesOpts{TurnIndex: new(1)})
			if err != nil || page.TotalCount != 3 || !slices.Equal(page.PromptStarts, []int{0, 1}) ||
				!slices.Equal(page.PromptPreviews, []string{"older", "next"}) || len(page.Updates) != 2 ||
				page.Updates[1].(map[string]any)["msgSeq"] != 2 {
				t.Fatal(page, err)
			}
			meta, err := host.SessionUpdates(t.Context(), item.ID, dir, capri.SessionUpdatesOpts{Detail: capri.DetailMeta, Limit: new(1)})
			if err != nil || meta.Updates != nil || !meta.HasMore || !slices.Equal(meta.PromptPreviews, page.PromptPreviews) {
				t.Fatal(meta, err)
			}
			peer.emit(protocol.Event{Type: protocol.Done})
			// A queued turn reuses the settled prefix before idle refresh.
			current.mu.Lock()
			current.begin(protocol.Prompt{ID: "queued", Blocks: []capri.ContentBlock{
				{"type": "image", "data": "data"}, {"type": "text", "text": "last"},
			}})
			current.mu.Unlock()
			tail, err := host.SessionUpdates(t.Context(), item.ID, dir, capri.SessionUpdatesOpts{Offset: new(int64(-3)), Limit: new(2)})
			if err != nil || tail.TotalCount != 6 || !tail.HasMore || !slices.Equal(tail.PromptStarts, []int{0, 1, 4}) ||
				!slices.Equal(tail.PromptPreviews, []string{"older", "next", "last"}) || len(tail.Updates) != 2 ||
				tail.Updates[0].(map[string]any)["msgSeq"] != 3 || driver.reads.Load() != 1 {
				t.Fatal(tail, err)
			}
		})
	}
}

func TestArchiveLegacyTranscript(t *testing.T) {
	dir := t.TempDir()
	old := &testDriver{kind: "codex"}
	host := newTestManager(dir, old)
	id := createForTest(t, host, old.kind, dir)
	sendForTest(t, host, id, "local")
	old.get(id).emit(protocol.Event{Type: protocol.Done})
	host.Shutdown()
	path := filepath.Join(host.dir, id+".jsonl")
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	driver := &archiveFixture{testDriver: testDriver{kind: old.kind}, replayErr: errors.New("unavailable")}
	restored := newTestManager(dir, driver)
	defer restored.Shutdown()
	row := driver.row("shared-native-id", dir, "native title")
	row.Updated = time.Now().UnixMilli() + 100
	restored.mergeArchive(driver.kind, driver, []protocol.DiscoveredSession{row}, 0)
	page, err := restored.SessionUpdates(t.Context(), id, dir)
	if err != nil || !slices.Equal(page.PromptPreviews, []string{"local"}) {
		t.Fatal("lost the legacy fallback", page, err)
	}
	driver.replayErr = nil
	sendForTest(t, restored, id, "next")
	page, err = restored.SessionUpdates(t.Context(), id, dir)
	if err != nil || !slices.Equal(page.PromptPreviews, []string{"older", "next"}) {
		t.Fatal("did not switch to native replay", page, err)
	}
	driver.get(id).emit(protocol.Event{Type: protocol.Done})
	if after, err := os.Stat(path); err != nil || after.Size() != before.Size() {
		t.Fatal("changed legacy history", err)
	}
}

func TestArchiveVerifiedMigration(t *testing.T) {
	for _, mode := range []string{"complete", "partial", "changed", "empty"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			old := &testDriver{kind: "dsh"}
			host := newTestManager(dir, old)
			id := createForTest(t, host, old.kind, dir)
			sendForTest(t, host, id, "original")
			old.get(id).emit(protocol.Event{Type: protocol.Text, Text: "answer"})
			old.get(id).emit(protocol.Event{Type: protocol.Done})
			current, _ := host.lookup(id)
			rows, err := current.history(t.Context())
			host.Shutdown()
			if err != nil || len(rows) != 3 {
				t.Fatal(rows, err)
			}
			switch mode {
			case "partial":
				rows = rows[:1]
			case "changed":
				update := rows[1]["params"].(map[string]any)["update"].(map[string]any)
				update["content"] = map[string]any{"type": "text", "text": "different"}
			case "empty":
				rows = rows[:0]
			}
			driver := &archiveFixture{testDriver: testDriver{kind: old.kind}, rows: rows}
			restored := newTestManager(dir, driver)
			defer restored.Shutdown()
			page, err := restored.SessionUpdates(t.Context(), id, dir)
			if err != nil || !slices.Equal(page.PromptPreviews, []string{"original"}) {
				t.Fatal(page, err)
			}
			_, err = os.Stat(current.path(".jsonl"))
			if mode != "complete" {
				if err != nil {
					t.Fatal("discarded unverified history", err)
				}
				return
			}
			if !errors.Is(err, os.ErrNotExist) {
				t.Fatal("retained verified duplicate", err)
			}
			record, err := readRecord(current.path(".json"))
			if err != nil || !record.NativeReplay || !record.Persisted || record.Title != "" {
				t.Fatal(record, err)
			}
		})
	}
}

func TestArchiveSnapshotAndConcurrentLists(t *testing.T) {
	dir := t.TempDir()
	one, two := &archiveFixture{testDriver: testDriver{kind: "dsh"}}, &archiveFixture{testDriver: testDriver{kind: "codex"}}
	row := one.row("same-id", dir, "first")
	other := two.row("same-id", dir, "second")
	one.items = []protocol.DiscoveredSession{row, row}
	two.items = []protocol.DiscoveredSession{other}
	m := newTestManager(dir, one, two)
	defer m.Shutdown()
	if len(m.Snapshot().Roster) != 0 || one.scans.Load()+two.scans.Load() != 0 {
		t.Fatal("startup ran the CLIs")
	}
	var group sync.WaitGroup
	for range 6 {
		group.Go(func() {
			rows, _, _, err := m.ListSessions(t.Context())
			if err != nil || len(rows) != 2 {
				t.Error(rows, err)
			}
		})
		group.Go(func() {
			v, err := m.WorkspaceSummaries(t.Context(), new(1))
			if err != nil || len(v.([]any)) != 1 {
				t.Error(v, err)
			}
		})
	}
	group.Wait()
	if one.scans.Load() != 1 || two.scans.Load() != 1 || one.reads.Load()+two.reads.Load() != 0 {
		t.Fatal("scans not shared or transcripts loaded eagerly")
	}
	if _, err := os.Stat(m.dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("unrequested index persisted")
	}
	refresh := func() {
		m.archiveMu.Lock()
		m.archiveChecked = time.Time{}
		m.archiveMu.Unlock()
		m.refreshArchives(t.Context())
	}
	one.failure = errors.New("provider unavailable")
	two.items[0].Title = "changed"
	refresh()
	if m.SessionStateOf(row.ID).Title != "first" || m.SessionStateOf(other.ID).Title != "changed" {
		t.Fatal("independent updates were lost")
	}
	one.failure = nil
	one.items = nil
	refresh()
	if m.HasSession(row.ID) || !m.HasSession(other.ID) {
		t.Fatal("complete snapshot failed to remove the archived thread")
	}
}

func TestArchivePinAndHiddenAlias(t *testing.T) {
	dir := t.TempDir()
	driver := &archiveFixture{testDriver: testDriver{kind: "codex"}}
	row := driver.row("external", dir, "external title")
	alias := driver.row("shared-native-id", dir, "Capri session")
	driver.items = []protocol.DiscoveredSession{row, alias}
	host := newTestManager(dir, driver)
	defer host.Shutdown()
	local := createForTest(t, host, driver.kind, dir)
	rows, _, _, err := host.ListSessions(t.Context())
	if err != nil || len(rows) != 2 || !host.HasSession(local) || host.HasSession(alias.ID) {
		t.Fatal(rows, err)
	}
	sendForTest(t, host, row.ID, "now")
	peer := driver.get(row.ID)
	if peer.opened.NativeID != row.NativeID {
		t.Fatal("created a new native conversation")
	}
	peer.emit(protocol.Event{Type: protocol.Text, Text: "partial"})
	driver.items[0].Updated = time.Now().UnixMilli() + 100
	host.mergeArchive(driver.kind, driver, driver.items, time.Now().UnixMilli())
	host.expireArchiveData(time.Now().Add(time.Minute))
	for range 2 {
		page, err := host.SessionUpdates(t.Context(), row.ID, dir)
		if err != nil || !slices.Equal(page.PromptPreviews, []string{"older", "now"}) || len(page.Updates) != 3 || driver.reads.Load() != 1 {
			t.Fatal("replayed an in-flight event twice", page, err)
		}
		page.Updates[0].(map[string]any)["params"] = nil
	}
	peer.emit(protocol.Event{Type: protocol.Done})
	if _, err := host.SessionUpdates(t.Context(), row.ID, dir); err != nil {
		t.Fatal(err)
	}
	host.expireArchiveData(time.Now().Add(time.Minute))
	if _, err := host.SessionUpdates(t.Context(), row.ID, dir); err != nil || driver.reads.Load() != 3 {
		t.Fatal("idle transcript was not released", err, driver.reads.Load())
	}
	if _, err := os.Stat(filepath.Join(host.dir, row.ID+".jsonl")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("duplicated a provider transcript")
	}
	if _, err := host.SessionDelete(t.Context(), local); err != nil {
		t.Fatal(err)
	}
	host.mergeArchive(driver.kind, driver, driver.items, time.Now().UnixMilli())
	if host.HasSession(alias.ID) || host.HasSession(local) {
		t.Fatal("deleted Host record reappeared under native alias")
	}
}
