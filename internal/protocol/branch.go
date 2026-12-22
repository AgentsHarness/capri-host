package protocol

import (
	"context"
	"errors"
	"strings"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// A driver opts in to native names. Other drivers keep host-only titles.
type NativeRenamer interface {
	Rename(context.Context, Peer, string) (string, error)
}

// Compact returns after completion. An optional native end event enriches
// the result before return. The session owner publishes the manual lifecycle.
type Compactor interface {
	Compact(context.Context, string) (map[string]any, error)
}

const (
	CompactStarted   Kind = "auto_compact_started"
	CompactCompleted Kind = "auto_compact_completed"
	CompactFailed    Kind = "auto_compact_failed"
	CompactCancelled Kind = "auto_compact_cancelled"
)

// CompactOutcome keeps the synchronous reply and the single terminal event in sync.
func CompactOutcome(native Kind, message string, err error) (Kind, error) {
	switch {
	case native == CompactCancelled || errors.Is(err, context.Canceled):
		return CompactCancelled, ErrConflict
	case err != nil:
		return CompactFailed, err
	case native == CompactFailed:
		if message == "" {
			message = "压缩失败"
		}
		return CompactFailed, errors.New(message)
	default:
		return CompactCompleted, nil
	}
}

type Compaction struct {
	Reason                    string
	TokensBefore, TokensAfter int64
	WillRetry                 bool
}

// Branch must not switch or write to the source session. Only clone/fork
// return a new, independently resumable native session for the host to index.
type Brancher interface {
	Branch(ctx context.Context, source HistorySource, action capri.BranchAction, entryID string) (BranchResult, error)
}

// Rewinder acts on the source. Providers must validate the locator again at
// execution and report only confirmed native changes. Preview is read-only.
type Rewinder interface {
	Rewind(context.Context, capri.RewindRequest) (capri.RewindResult, error)
}

type WorktreeResumer interface {
	ResumeWorktree(context.Context, capri.WorktreeResumeRequest) (map[string]any, error)
}

type BranchResult struct {
	Data    capri.BranchResult
	Session *DiscoveredSession
}

// BranchPreview bounds picker text and labels. Fork returns the full prompt.
func BranchPreview(text string) string {
	return PromptPreview(text, 180)
}

// PromptPreview copies at most limit runes, so a short label neither
// converts a whole paste to runes nor keeps its backing string alive.
func PromptPreview(text string, limit int) string {
	text = strings.TrimSpace(text)
	var preview strings.Builder
	preview.Grow(min(len(text), max(0, limit)))
	for _, r := range text {
		if limit <= 0 {
			break
		}
		preview.WriteRune(r)
		limit--
	}
	return preview.String()
}
