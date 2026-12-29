package runtime

import (
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func TestMergeArchiveRecordPreservesNewerTitle(t *testing.T) {
	s := &session{
		record: Record{
			ID:        "opencode_1",
			NativeID:  "ses_1",
			Runtime:   "opencode",
			Cwd:       "/tmp/repo",
			Title:     "renamed-title",
			Updated:   2000,
			Persisted: true,
		},
	}
	changed := s.mergeArchiveRecord(protocol.DiscoveredSession{
		HistorySource: protocol.HistorySource{ID: "opencode_1", NativeID: "ses_1", Cwd: "/tmp/repo"},
		Title:         "old-native-title",
		Updated:       1500,
	})
	if changed {
		t.Fatalf("older archive snapshot should not overwrite newer title")
	}
	if s.record.Title != "renamed-title" {
		t.Fatalf("title reverted to %q, want %q", s.record.Title, "renamed-title")
	}
}

func TestBeginReplaySeedsEmptyArchiveDataBeforeFirstSettlement(t *testing.T) {
	s := &session{
		record: Record{
			ID:           "opencode_new",
			NativeReplay: true,
			Persisted:    false,
		},
		archiveRevision: 3,
	}
	s.beginReplay()
	if s.archiveData == nil || s.archiveData.revision != 3 {
		t.Fatalf("expected empty archiveSnapshot at revision 3, got %+v", s.archiveData)
	}
}

func TestResolveModelDisplayNameHumanizesDSHTuple(t *testing.T) {
	m := &Manager{dir: t.TempDir()}
	got := m.resolveModelDisplayName(nil, `["magpie","mba/deepseek/deepseek-flash"]`)
	if got != "mba/deepseek/deepseek-flash" {
		t.Fatalf("resolveModelDisplayName = %q, want %q", got, "mba/deepseek/deepseek-flash")
	}
}
