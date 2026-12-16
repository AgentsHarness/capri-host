package protocol

import "context"

// SessionArchive reads the runtime's own conversations without opening a
// writable session. A successful list is a complete snapshot of visible roots.
type SessionArchive interface {
	ArchiveID(nativeID string) string
	CloseArchive()
	ArchiveSessions(context.Context) ([]DiscoveredSession, error)
	Replay(context.Context, HistorySource) ([]map[string]any, error)
}
