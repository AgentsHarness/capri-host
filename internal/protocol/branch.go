package protocol

import "context"

// A driver opts in to native names. Other drivers keep host-only titles.
type NativeRenamer interface {
	Rename(context.Context, Peer, string) (string, error)
}

type Compactor interface {
	Compact(context.Context, string) (map[string]any, error)
}

const (
	CompactStarted   Kind = "auto_compact_started"
	CompactCompleted Kind = "auto_compact_completed"
	CompactFailed    Kind = "auto_compact_failed"
	CompactCancelled Kind = "auto_compact_cancelled"
)

type Compaction struct {
	Reason                    string
	TokensBefore, TokensAfter int64
	WillRetry                 bool
}

// Branch must not switch or write to the source session. Only clone/fork
// return a new, independently resumable native session for the host to index.
type Brancher interface {
	Branch(ctx context.Context, source HistorySource, action, entryID string) (BranchResult, error)
}

type BranchResult struct {
	Data    map[string]any
	Session *DiscoveredSession
}
