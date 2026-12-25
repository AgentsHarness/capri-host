package protocol

import (
	"context"
	"os"
	"path/filepath"
)

// SessionArchive reads the runtime's own conversations without opening a
// writable session. A successful list is a complete snapshot of visible roots.
type SessionArchive interface {
	ArchiveID(nativeID string) string
	CloseArchive()
	ArchiveSessions(context.Context) ([]DiscoveredSession, error)
	Replay(context.Context, HistorySource) ([]map[string]any, error)
}

// Some older Host transcripts omitted native items. Supplement the decoded
// local view without replacing its messages, prompt IDs or on-disk record.
type HistorySupplement interface {
	SupplementHistory(context.Context, HistorySource, []map[string]any) []map[string]any
}

// An agent may commit a turn without an attached Host peer. Its notification
// identifies a single row to reread from the native, visible catalog.
type ActiveArchive interface {
	SessionArchive
	ArchiveChanges() <-chan string
	ArchiveSession(context.Context, string) (DiscoveredSession, error)
}

type HistoryMatch struct {
	DiscoveredSession
	Snippet string
}

// SessionLibrary operates on native identities resolved by the Host. The
// archive list is distinct from the regular visible conversation catalog.
type SessionLibrary interface {
	SessionArchive
	SearchHistory(context.Context, string, int, func([]HistoryMatch)) ([]HistoryMatch, error)
	ArchivedSessions(context.Context) ([]DiscoveredSession, error)
	ChangeArchive(context.Context, HistorySource, string) error
}

// StoreArchive lets a SessionStore-backed runtime expose archived conversations
// and archive/restore/delete operations without joining Manager's file index.
type StoreArchive interface {
	ArchivedSessions(context.Context) ([]DiscoveredSession, error)
	ChangeArchive(context.Context, HistorySource, string) (DiscoveredSession, error)
}

// Direct deletion is independent of archive support and legacy index hiding.
type NativeDeleter interface {
	DeleteNative(context.Context, HistorySource) error
}

// SameWorkspace compares a native working directory to the path the Host
// opened. CLIs can resolve symlinks such as /var on macOS. Keep the public
// spelling, and only accept aliases that identify the same directory.
func SameWorkspace(left, right string) bool {
	if !filepath.IsAbs(left) || !filepath.IsAbs(right) {
		return false
	}
	if left == right {
		return true
	}
	a, err := os.Stat(left)
	if err != nil || !a.IsDir() {
		return false
	}
	b, err := os.Stat(right)
	return err == nil && os.SameFile(a, b)
}
