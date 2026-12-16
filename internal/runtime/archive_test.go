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
)

type archiveFixture struct {
	testDriver
	items   []protocol.DiscoveredSession
	failure error
	scans   atomic.Int32
	reads   atomic.Int32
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
	return []map[string]any{{"method": "session/update", "params": map[string]any{"sessionId": source.ID, "_meta": map[string]any{"promptId": "old"}, "update": map[string]any{"sessionUpdate": "user_message_chunk", "content": map[string]any{"type": "text", "text": "older"}}}}}, nil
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
