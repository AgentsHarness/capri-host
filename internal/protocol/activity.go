package protocol

import (
	"context"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Driver-level reads don't open, focus or revive an agent. Translate native
// owner/child IDs to public IDs before returning. Partial data can add rows,
// but cannot prove absence. All sources must honor context cancellation.
type ActivityRows[T any] struct {
	Items   []T
	Partial bool
}
type TaskRegistry interface {
	ActivityTasks(context.Context, HistorySource) (ActivityRows[capri.ActivityTask], error)
}
type SubagentRegistry interface {
	ActivitySubagents(context.Context, HistorySource) (ActivityRows[capri.ActivitySubagent], error)
}
type TaskProber interface {
	ActivityProbe(context.Context, HistorySource) (ActivityRows[capri.ActivityProcess], error)
}
type TaskLogger interface {
	ActivityLog(context.Context, HistorySource, string) (*capri.TaskLog, error)
}
type TaskKiller interface {
	KillActivityTask(context.Context, HistorySource, string, string) (capri.TaskKillResult, error)
}
type SubagentCanceller interface {
	CancelActivitySubagent(context.Context, HistorySource, string) (map[string]any, error)
}

// SubagentMessenger verifies the destination belongs to the given parent
// session before delivering or queuing the message.
type SubagentMessenger interface {
	MessageActivitySubagent(context.Context, HistorySource, capri.SubagentMessagePayload) (map[string]any, error)
}

type TerminalBackgrounder interface {
	BackgroundTerminal(context.Context, HistorySource, string) (any, error)
}

// Native backends may verify a non-resident session against their own
// storage for read-only probes and logs, without attaching it.
type StoredActivity interface{ HasStoredActivity(id, cwd string) bool }
