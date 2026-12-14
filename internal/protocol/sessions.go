package protocol

import (
	"context"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Sessions is the host-facing contract for an existing session. A normal
// driver delegates this entire API to runtime.Manager. A native backend can
// also implement it to retain its own roster and persistence semantics.
type Sessions interface {
	Snapshot() capri.Status
	HasSession(sessionID string) bool
	SessionStateOf(sessionID string) *capri.SessionState
	PromptWithOpts(ctx context.Context, sessionID string, blocks []capri.ContentBlock, opts capri.PromptOpts) (stopReason string, meta map[string]any, err error)
	CancelWithMeta(sessionID string, meta map[string]any)
	QueueStatus(sessionID string) map[string]any
	LoadSession(ctx context.Context, sessionID, cwd string, meta ...map[string]any) (map[string]any, error)
	ResumeSession(ctx context.Context, sessionID, cwd string, meta ...map[string]any) (map[string]any, error)
	ListSessions(ctx context.Context, opts ...capri.ListSessionsOpts) (sessions []any, nextCursor string, meta map[string]any, err error)
	SessionDelete(ctx context.Context, sessionID string) (map[string]any, error)
	CloseSession(ctx context.Context, sessionID string) (map[string]any, error)
	RenameSession(ctx context.Context, sessionID, title string) (map[string]any, error)
	SessionInfo(sessionID string) *capri.Info
	SessionUpdates(ctx context.Context, sessionID, cwd string, opts ...capri.SessionUpdatesOpts) (capri.UpdatesPage, error)
	RespondClientRequest(requestID string, result map[string]any, errMsg string) error
	SetModel(ctx context.Context, sessionID, modelID, reasoningEffort string, contextWindow uint64) (warning string, err error)
	SessionDetails(ctx context.Context, sessionID string) (any, error)
	SessionUsage(ctx context.Context, sessionID string) (any, error)
	UsageReport(ctx context.Context, cwd, sessionID string, from, to int64) (*capri.UsageReport, error)
	SessionStats(ctx context.Context, cwd, sessionID string) (*capri.Stats, error)
	GitInfo(ctx context.Context, sessionID, cwd string) (map[string]any, error)
}
