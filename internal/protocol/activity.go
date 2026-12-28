package protocol

import (
	"context"
	"encoding/json"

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

// TaskHistoryReporter marks drivers whose complete ActivityTasks snapshots
// include finished tasks too. Drivers that only list live terminals omit
// bgCount instead of reporting an undercounted history total.
type TaskHistoryReporter interface{ ReportsHistoricalTasks() bool }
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

// ActivityUpdate uses the same owner checks and wire format for live and replayed activity.
func ActivityUpdate(sessionID string, event Event) map[string]any {
	var payload any
	switch event.Type {
	case TaskBackgrounded, TaskCompleted:
		task := event.Task
		if task == nil || task.TaskID == "" || task.SessionID != "" && task.SessionID != sessionID {
			return nil
		}
		row := *task
		row.SessionID = sessionID
		row.Running = event.Type == TaskBackgrounded
		payload = row
	case SubagentSpawned, SubagentProgress, SubagentFinished:
		agent := event.Subagent
		if agent == nil || agent.SubagentID == "" || agent.ParentSessionID != "" && agent.ParentSessionID != sessionID || agent.ChildSessionID == sessionID {
			return nil
		}
		row := *agent
		row.ParentSessionID = sessionID
		payload = row
	default:
		return nil
	}
	raw, err := json.Marshal(payload)
	var update map[string]any
	if err != nil || json.Unmarshal(raw, &update) != nil {
		return nil
	}
	update["sessionUpdate"] = string(event.Type)
	if event.Type == SubagentFinished {
		update["status"] = event.SubagentStatus
	}
	if (event.Type == SubagentFinished || event.Type == TaskCompleted) && event.Text != "" {
		update["output"] = event.Text
	}
	return update
}
