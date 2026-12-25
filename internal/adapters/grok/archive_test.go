package grok

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestGrokArchiveStoreLifecycle(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "grok-archived.json")
	cwd := t.TempDir()

	d := &Driver{archives: newArchiveStore(file)}

	// Archive a session.
	src := protocol.HistorySource{ID: "grok-s1", NativeID: "grok-s1", Cwd: cwd}
	got, err := d.ChangeArchive(t.Context(), src, capri.ArchiveSession)
	if err != nil {
		t.Fatalf("archive failed: %v", err)
	}
	if got.ID != "grok-s1" || !protocol.SameWorkspace(got.Cwd, cwd) {
		t.Fatalf("unexpected archived record: %+v", got)
	}
	if _, err := os.Stat(file); err != nil {
		t.Fatalf("expected archive file to persist: %v", err)
	}

	// Reload from disk in a fresh Driver instance.
	reloaded := &Driver{archives: newArchiveStore(file)}
	list, err := reloaded.ArchivedSessions(t.Context())
	if err != nil || len(list) != 1 || list[0].ID != "grok-s1" {
		t.Fatalf("unexpected reloaded archive list: %+v %v", list, err)
	}
	hidden := reloaded.archivedIDs()
	if !hidden["grok-s1"] {
		t.Fatalf("expected grok-s1 in archivedIDs: %+v", hidden)
	}

	// Workspace mismatch is rejected.
	otherCwd := t.TempDir()
	if _, err := reloaded.ChangeArchive(t.Context(), protocol.HistorySource{ID: "grok-s1", NativeID: "grok-s1", Cwd: otherCwd}, capri.RestoreSession); err != protocol.ErrConflict {
		t.Fatalf("expected ErrConflict on mismatched cwd restore, got %v", err)
	}

	// Restore removes from archive.
	if _, err := reloaded.ChangeArchive(t.Context(), src, capri.RestoreSession); err != nil {
		t.Fatalf("restore failed: %v", err)
	}
	if list, err := reloaded.ArchivedSessions(t.Context()); err != nil || len(list) != 0 {
		t.Fatalf("expected empty archive after restore, got %+v %v", list, err)
	}

	// Re-archive and delete archived removes entry.
	if _, err := reloaded.ChangeArchive(t.Context(), src, capri.ArchiveSession); err != nil {
		t.Fatalf("re-archive failed: %v", err)
	}
	if _, err := reloaded.ChangeArchive(t.Context(), src, capri.DeleteArchivedSession); err != nil {
		t.Fatalf("delete archived failed: %v", err)
	}
	if list, err := reloaded.ArchivedSessions(t.Context()); err != nil || len(list) != 0 {
		t.Fatalf("expected empty archive after delete, got %+v %v", list, err)
	}
}
