package protocol

import (
	"context"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// SessionRecords is shared by the Host index and drivers that own their roster.
// Reading history or refocusing a busy session must not create a second peer.
type SessionRecords interface {
	SessionStateOf(sessionID string) *capri.SessionState
	LoadSession(ctx context.Context, sessionID, cwd string, meta ...map[string]any) (map[string]any, error)
	ResumeSession(ctx context.Context, sessionID, cwd string, meta ...map[string]any) (map[string]any, error)
	SessionDelete(ctx context.Context, sessionID string) (map[string]any, error)
	CloseSession(ctx context.Context, sessionID string) (map[string]any, error)
	RenameSession(ctx context.Context, sessionID, title string) (map[string]any, error)
	SessionUpdates(ctx context.Context, sessionID, cwd string, opts ...capri.SessionUpdatesOpts) (capri.UpdatesPage, error)
}

type SessionCatalog interface {
	SessionRecords
	Snapshot() capri.Status
	HasSession(sessionID string) bool
	ListSessions(ctx context.Context, opts ...capri.ListSessionsOpts) (sessions []any, nextCursor string, meta map[string]any, err error)
}

// SessionStore is optional. These drivers publish their own events and own the
// lifetime of peers borrowed through Open. Other drivers only need Driver + Peer.
type SessionStore interface {
	Driver
	SessionCatalog
	Shutdown()
}

// SessionIDMatcher recognizes unloaded history without opening it. A live
// roster entry always participates in ownership checks, including collisions.
type SessionIDMatcher interface {
	OwnsSessionID(string) bool
}

// SessionSeedPolicy checks provider-specific creation and restoration metadata.
type SessionSeedPolicy interface {
	CheckSessionSeeds(capri.RuntimeInfo, []map[string]any, ...map[string]any) error
}

// Sessions is the HTTP consumer's view of a Host. Optional controls are
// projected by the Host and do not form part of the driver contract.
type Sessions interface {
	SessionCatalog
	PromptWithOpts(ctx context.Context, sessionID string, blocks []capri.ContentBlock, opts capri.PromptOpts) (stopReason string, meta map[string]any, err error)
	CancelWithMeta(sessionID string, meta map[string]any)
	QueueStatus(sessionID string) map[string]any
	SessionInfo(sessionID string) *capri.Info
	RespondClientRequest(requestID string, result map[string]any, errMsg string) error
	SetModel(ctx context.Context, sessionID, modelID, reasoningEffort string, contextWindow uint64) (warning string, err error)
	SessionDetails(ctx context.Context, sessionID string) (any, error)
	SessionUsage(ctx context.Context, sessionID string) (any, error)
	UsageReport(ctx context.Context, cwd, sessionID string, from, to int64) (*capri.UsageReport, error)
	SessionStats(ctx context.Context, cwd, sessionID string) (*capri.Stats, error)
	GitInfo(ctx context.Context, sessionID, cwd string) (map[string]any, error)
}

// LegacySessions is the sole compatibility target for clients that omit the
// session ID or use opaque historical IDs predating driver registration.
type LegacySessions interface {
	SessionStore
	LegacySessionIDs()
	PromptWithOpts(context.Context, string, []capri.ContentBlock, capri.PromptOpts) (string, map[string]any, error)
	CancelWithMeta(string, map[string]any)
}
