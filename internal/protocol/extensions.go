package protocol

import (
	"context"
	"encoding/json"
)

// SessionExtensions is optional. A driver registers only its own compiled
// actions. The Host supplies the resolved native identity separately from
// the provider-specific JSON parameters.
type SessionExtensions interface {
	SessionExtensions() []Extension
}

type Extension struct {
	Name       string // Relative action, e.g. "memory/list".
	Capability string // Qualified key, e.g. "grok.memory".
	Idle       bool
	Run        func(context.Context, HistorySource, json.RawMessage) (any, error)
}

// Goals is an optional binding between a session owner and a goal engine.
// All operations use the public session ID, including goal_updated events.
type Goals interface {
	GoalSet(ctx context.Context, sessionID, objective string, tokenBudget int64) (map[string]any, error)
	GoalStatus(sessionID string) (map[string]any, error)
	GoalPause(sessionID string) (map[string]any, error)
	GoalResume(sessionID string) (map[string]any, error)
	GoalClear(sessionID string) (map[string]any, error)
}
