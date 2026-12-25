package protocol

import (
	"context"
	"encoding/json"
	"time"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// SessionExtensions is optional. A driver registers only its own compiled
// actions. The Host supplies the resolved native identity separately from
// the provider-specific JSON parameters.
type SessionExtensions interface {
	SessionExtensions() []Extension
}

type Extension struct {
	Name           string // Relative action, e.g. "memory/list".
	Capability     string // Qualified key, e.g. "example.notes".
	Idle           bool
	Live           bool          // Resolve a cold session before accessing attached native services.
	RuntimeScoped  bool          // Allow read-only catalog execution with runtimeId and no sessionId.
	Timeout        time.Duration // Includes waiting for the session operation lock.
	WorkspaceWrite bool
	GitSyncActions []string // The subset of write operations that modify remote repositories.
	Run            func(context.Context, HistorySource, json.RawMessage) (any, error)
	// Per-session processes have no global lookup table. A live action may
	// use the resolved peer directly, under the same operation lock as Run.
	RunPeer func(context.Context, Peer, json.RawMessage) (any, error)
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

// ProviderExtensions binds device and workspace operations. A driver can
// also accept an explicit session, or supply its own active context.
type ProviderExtensions interface {
	ProviderExtensions() []ProviderAction
}

// PromptExtensions are private features invoked through the prompt channel.
// They grant no HTTP routes.
type PromptExtensions interface {
	PromptExtensions() []string
}

type ProviderAction struct {
	Path       string // Compiled wire path in this driver's namespace.
	Capability string
	// Additional read grants that allow access to a filtered inventory.
	ReadAlternatives []string
	Get              bool // Defaults to POST.
	SessionRequired  bool
	ActiveSession    func(cwd string) string
	WorkspaceWrite   bool
	GitSyncActions   []string
	Run              ProviderHandler
}

type ProviderHandler func(context.Context, ExtensionRequest) (map[string]any, error)

// ExtensionRequest keeps the validated public target separate from the
// provider's parameters. SessionCwd is authoritative for a live session.
type ExtensionRequest struct {
	capri.Target
	RuntimeID         string
	NewSessionID      string
	Body              json.RawMessage
	SessionCwd        string
	Capabilities      map[string]bool
	WorkspaceReadOnly bool
	SetModel          func(model, effort string, window uint64) (string, error)
}

func (r ExtensionRequest) Decode(dst any) error {
	if len(r.Body) == 0 {
		return nil
	}
	if err := json.Unmarshal(r.Body, dst); err != nil {
		return ErrInvalid
	}
	return nil
}
