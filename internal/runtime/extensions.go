package runtime

import (
	"context"
	"encoding/json"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

var extensionName = regexp.MustCompile(`^[a-zA-Z0-9_-]+(/[a-zA-Z0-9_-]+)*$`)

// The route table is fixed at construction. Only availability and grants
// can change afterwards. A driver cannot bind another provider's namespace.
func (m *Manager) registerExtensions(driver protocol.Driver) {
	provider, ok := driver.(protocol.SessionExtensions)
	if !ok {
		return
	}
	id := driver.Info().ID
	actions := slices.Clone(provider.SessionExtensions())
	seen := make(map[string]bool)
	for _, action := range actions {
		owner, feature, _ := strings.Cut(action.Capability, ".")
		if owner != id || owner == "host" || feature == "" || !extensionName.MatchString(id) ||
			!extensionName.MatchString(action.Name) || action.Run == nil || seen[action.Name] {
			panic("invalid or duplicate session extension: " + id + "/" + action.Name)
		}
		seen[action.Name] = true
	}
	m.privateExtensions[id] = actions
}

func (m *Manager) filterDriverExtensions(driver protocol.Driver, info capri.RuntimeInfo, caps map[string]bool) {
	_, goals := driver.(protocol.Goals)
	caps[capri.HostGoal] = info.Available && goals && caps[capri.HostGoal]
	caps[capri.HostGoalManage] = caps[capri.HostGoal] && caps[capri.HostGoalManage]
	grok := info.Available && info.ID == "grok" && m.opaque != nil && m.opaque.Info().ID == info.ID
	for key, enabled := range caps {
		if !enabled || key == capri.HostGoal || key == capri.HostGoalManage {
			continue
		}
		if key == capri.Billing {
			caps[key] = grok && capri.NativeExtensionAllowed(info.Capabilities, capri.GrokBilling)
			continue
		}
		if strings.HasPrefix(key, "grok.") {
			caps[key] = grok && capri.NativeExtensionAllowed(info.Capabilities, key)
			continue
		}
		owner, _, qualified := strings.Cut(key, ".")
		if !qualified {
			continue
		}
		granted := info.Available && owner == info.ID && capri.NativeExtensionAllowed(info.Capabilities, key)
		caps[key] = granted && slices.ContainsFunc(m.privateExtensions[owner], func(action protocol.Extension) bool {
			return action.Capability == key || action.Capability == key+".manage"
		})
	}
}

func (m *Manager) GoalController(target capri.Target, runtimeID string, manage, idle bool) (protocol.Goals, error) {
	if target.SessionID == "" {
		return nil, protocol.ErrUnsupported
	}
	owner, err := m.resolve(target.SessionID)
	if err != nil {
		return nil, err
	}
	info := m.runtimeInfo(owner.driver)
	engine, ok := owner.driver.(protocol.Goals)
	if !ok || !info.Capabilities[capri.HostGoal] || manage && !info.Capabilities[capri.HostGoalManage] {
		return nil, protocol.ErrUnsupported
	}
	state := owner.state()
	if state == nil || runtimeID != "" && runtimeID != state.RuntimeID || target.Cwd != "" && filepath.Clean(target.Cwd) != filepath.Clean(state.Cwd) {
		return nil, protocol.ErrNotFound
	}
	if idle && (state.Busy || state.AwaitingInput || state.Compacting) {
		return nil, protocol.ErrBusy
	}
	return engine, nil
}

func (m *Manager) SessionExtensions() []protocol.Extension {
	var actions []protocol.Extension
	for _, registered := range m.privateExtensions {
		actions = append(actions, registered...)
	}
	return actions
}

// Use the same identity and operation lock as branching. An idle-only
// extension must not race a new prompt, close or deletion on a managed peer.
func (m *Manager) RunSessionExtension(ctx context.Context, target capri.Target, runtimeID string, action protocol.Extension, raw json.RawMessage) (any, error) {
	if target.SessionID == "" {
		return nil, protocol.ErrInvalid
	}
	driver, source, release, err := m.historyOwner(target.SessionID, runtimeID, target.Cwd, action.Idle)
	if err != nil {
		return nil, err
	}
	defer release()
	info := m.runtimeInfo(driver)
	if !info.Available || !info.Capabilities[action.Capability] || !strings.HasPrefix(action.Capability, info.ID+".") {
		return nil, protocol.ErrUnsupported
	}
	return action.Run(ctx, source, raw)
}
