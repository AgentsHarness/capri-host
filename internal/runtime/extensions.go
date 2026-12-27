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
var extensionKey = regexp.MustCompile(`^[a-zA-Z0-9_-]+(\.[a-zA-Z0-9_-]+)+$`)

type extensionSet struct {
	sessions    []protocol.Extension
	providers   []protocol.ProviderAction
	implemented map[string]bool
}

func isCatalogCapability(key string) bool {
	return strings.HasPrefix(key, "catalog.") && extensionKey.MatchString(key)
}

// Freeze the compiled actions at startup. Availability and permissions are
// read at dispatch time. No method or path is supplied by a client.
func (m *driverRegistry) registerExtensions(driver protocol.Driver) {
	id := driver.Info().ID
	set := extensionSet{implemented: make(map[string]bool)}
	validVendorKey := func(key string) bool {
		return id != "host" && strings.HasPrefix(key, id+".") && !strings.Contains(id, ".") && extensionKey.MatchString(key)
	}
	validSessionKey := func(key string) bool {
		return isCatalogCapability(key) || validVendorKey(key)
	}
	seen := make(map[string]bool)
	bind := func(name, key string, get, allowCatalog bool) {
		method := "POST "
		if get {
			method = "GET "
		}
		valid := validVendorKey(key)
		if allowCatalog {
			valid = validSessionKey(key)
		}
		if !valid || !extensionName.MatchString(name) || seen[method+name] {
			panic("invalid or duplicate extension: " + id + "/" + name)
		}
		seen[method+name] = true
		set.implemented[key] = true
	}
	if provider, ok := driver.(protocol.SessionExtensions); ok {
		set.sessions = slices.Clone(provider.SessionExtensions())
		for i, action := range set.sessions {
			if (action.Run == nil) == (action.RunPeer == nil) || action.RunPeer != nil && !action.Live || len(action.GitSyncActions) > 0 && !action.WorkspaceWrite {
				panic("invalid extension handler: " + action.Name)
			}
			bind(action.Name, action.Capability, false, true)
			set.sessions[i].GitSyncActions = slices.Clone(action.GitSyncActions)
		}
	}
	if provider, ok := driver.(protocol.ProviderExtensions); ok {
		set.providers = slices.Clone(provider.ProviderExtensions())
		for i, action := range set.providers {
			name, scoped := strings.CutPrefix(action.Path, capri.ExtensionPrefix+id+"/")
			if !scoped || action.Run == nil || action.SessionRequired && action.ActiveSession != nil || action.Get && action.WorkspaceWrite || len(action.GitSyncActions) > 0 && !action.WorkspaceWrite {
				panic("invalid provider action: " + action.Path)
			}
			bind(name, action.Capability, action.Get, false)
			for _, key := range action.ReadAlternatives {
				if !action.Get || !validVendorKey(key) {
					panic("invalid extension read grant: " + key)
				}
			}
			set.providers[i].ReadAlternatives = slices.Clone(action.ReadAlternatives)
			set.providers[i].GitSyncActions = slices.Clone(action.GitSyncActions)
		}
	}
	if provider, ok := driver.(protocol.PromptExtensions); ok {
		for _, key := range provider.PromptExtensions() {
			if !validSessionKey(key) {
				panic("invalid prompt extension: " + key)
			}
			set.implemented[key] = true
		}
	}
	m.extensions[id] = set
}

func (m *Manager) filterDriverExtensions(driver protocol.Driver, info capri.RuntimeInfo, caps map[string]bool) {
	_, goals := driver.(protocol.Goals)
	caps[capri.HostGoal] = info.Available && goals && caps[capri.HostGoal]
	caps[capri.HostGoalManage] = caps[capri.HostGoal] && caps[capri.HostGoalManage]
	implemented := m.registry.Load().extensions[info.ID].implemented
	for key, enabled := range caps {
		if !enabled || key == capri.HostGoal || key == capri.HostGoalManage || !strings.Contains(key, ".") {
			continue
		}
		dep := capri.NativeExtensionDependency(key)
		bound := implemented[key] && (!strings.Contains(dep, ".") || implemented[dep])
		if dep == capri.CatalogPluginsManage {
			// These actions share the plugins/manage handler and its inventory grant.
			bound = implemented[dep] && implemented[capri.CatalogPlugins] && info.Capabilities[capri.CatalogPlugins]
		}
		if dep == capri.CatalogMcpManage {
			// Sub-actions share the mcp/manage handler and its inventory grant.
			bound = implemented[dep] && implemented[capri.CatalogMcp] && info.Capabilities[capri.CatalogMcp]
		}
		caps[key] = info.Available && bound && capri.NativeExtensionAllowed(info.Capabilities, key)
	}
}

func (m *Manager) ProviderExtensions() []protocol.ProviderAction {
	var actions []protocol.ProviderAction
	for _, set := range m.registry.Load().extensions {
		for _, action := range set.providers {
			action.ReadAlternatives = slices.Clone(action.ReadAlternatives)
			actions = append(actions, action)
		}
	}
	return actions
}

// The route determines the provider. An explicit session can only narrow
// that choice, never redirect the operation to a different runtime.
func (m *Manager) RunProviderExtension(ctx context.Context, action protocol.ProviderAction, req protocol.ExtensionRequest) (map[string]any, error) {
	id, _, _ := strings.Cut(action.Capability, ".")
	registry := m.registry.Load()
	providers := registry.extensions[id].providers
	index := slices.IndexFunc(providers, func(bound protocol.ProviderAction) bool {
		return bound.Path == action.Path && bound.Get == action.Get && bound.Capability == action.Capability
	})
	if index < 0 {
		return nil, protocol.ErrUnsupported
	}
	action = providers[index]
	driver := registry.drivers[id]
	if driver == nil {
		return nil, protocol.ErrUnsupported
	}
	info := m.runtimeInfo(driver)
	allowed := func(key string) bool { return info.Capabilities[key] }
	if !info.Available || !allowed(action.Capability) && !slices.ContainsFunc(action.ReadAlternatives, allowed) {
		return nil, protocol.ErrUnsupported
	}
	if req.RuntimeID != "" && req.RuntimeID != id {
		return nil, protocol.ErrNotFound
	}
	if req.NewSessionID != "" && (!m.ownsSession(id, req.NewSessionID) || m.HasSession(req.NewSessionID)) {
		return nil, protocol.ErrConflict
	}
	if req.SessionID == "" && action.ActiveSession != nil {
		req.SessionID = action.ActiveSession(req.Cwd)
	}
	if req.SessionID != "" {
		owner, err := m.resolve(req.SessionID)
		if err != nil {
			return nil, err
		}
		if owner.driver.Info().ID != id {
			return nil, protocol.ErrUnsupported
		}
		state := owner.state()
		if state == nil || req.Cwd != "" && filepath.Clean(state.Cwd) != filepath.Clean(req.Cwd) {
			return nil, protocol.ErrNotFound
		}
		req.SessionCwd = state.Cwd
		req.SetModel = func(model, effort string, window uint64) (string, error) {
			result, err := m.SelectModel(ctx, capri.SetModelRequest{RuntimeID: id, SessionID: req.SessionID, ModelID: model, ReasoningEffort: effort, ContextWindow: window})
			return result.Warning, err
		}
	}
	req.RuntimeID = id
	req.Capabilities = info.Capabilities
	return action.Run(ctx, req)
}

func (m *Manager) ownsSession(runtimeID, id string) bool {
	owner, err := m.owner(id, true)
	return err == nil && owner.driver.Info().ID == runtimeID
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
	for _, registered := range m.registry.Load().extensions {
		actions = append(actions, registered.sessions...)
	}
	return actions
}

// ResolveCatalogExtension resolves a generic catalog.* action strictly on the
// target session's owning driver, or on runtimeID for explicitly RuntimeScoped
// reads and device-wide agent settings.
func (m *Manager) ResolveCatalogExtension(sessionID, runtimeID, actionName string) (protocol.Extension, error) {
	if actionName == "" || (sessionID == "" && runtimeID == "") {
		return protocol.Extension{}, protocol.ErrInvalid
	}
	if sessionID == "" {
		driver := m.registry.Load().drivers[runtimeID]
		if driver == nil || !driver.Info().Available {
			return protocol.Extension{}, protocol.ErrUnsupported
		}
		actions := m.registry.Load().extensions[runtimeID].sessions
		index := slices.IndexFunc(actions, func(bound protocol.Extension) bool {
			if strings.HasSuffix(bound.Capability, ".manage") && bound.Capability != capri.CatalogAgentsManage {
				return false
			}
			return bound.Name == actionName && isCatalogCapability(bound.Capability) &&
				bound.RuntimeScoped && !bound.Live && !bound.Idle && bound.Run != nil
		})
		if index < 0 {
			return protocol.Extension{}, protocol.ErrUnsupported
		}
		return actions[index], nil
	}
	owner, err := m.resolve(sessionID)
	if err != nil {
		return protocol.Extension{}, err
	}
	driverID := owner.driver.Info().ID
	if runtimeID != "" && runtimeID != driverID {
		return protocol.Extension{}, protocol.ErrNotFound
	}
	actions := m.registry.Load().extensions[driverID].sessions
	index := slices.IndexFunc(actions, func(bound protocol.Extension) bool {
		return bound.Name == actionName && isCatalogCapability(bound.Capability)
	})
	if index < 0 {
		return protocol.Extension{}, protocol.ErrUnsupported
	}
	return actions[index], nil
}

// Other driver-specific actions (e.g. MCP add/remove) use the route grant.
var catalogActionGrants = map[string]map[string]string{
	capri.CatalogMcpManage: {
		"toggleTool": capri.CatalogMcpToggleTool,
	},
	capri.CatalogPluginsManage: {
		"toggle": capri.CatalogPluginsToggle,
		"check":  capri.CatalogPluginsCheck,
		"update": capri.CatalogPluginsUpdate,
	},
}

func authorizeExtension(info capri.RuntimeInfo, capability string, raw json.RawMessage) error {
	if !info.Available || !info.Capabilities[capability] {
		return protocol.ErrUnsupported
	}
	grants := catalogActionGrants[capability]
	if grants == nil {
		return nil
	}
	var body struct {
		Action string `json:"action"`
	}
	if json.Unmarshal(raw, &body) != nil || body.Action == "" {
		return protocol.ErrInvalid
	}
	if grant := grants[body.Action]; grant != "" && !info.Capabilities[grant] {
		return protocol.ErrUnsupported
	}
	return nil
}

func (m *Manager) RunCatalogExtension(ctx context.Context, target capri.Target, runtimeID, actionName string, raw json.RawMessage) (any, error) {
	action, err := m.ResolveCatalogExtension(target.SessionID, runtimeID, actionName)
	if err != nil {
		return nil, err
	}
	if target.SessionID == "" {
		driver := m.registry.Load().drivers[runtimeID]
		if driver == nil {
			return nil, protocol.ErrUnsupported
		}
		if err := authorizeExtension(m.runtimeInfo(driver), action.Capability, raw); err != nil {
			return nil, err
		}
		if action.Timeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, action.Timeout)
			defer cancel()
		}
		return action.Run(ctx, protocol.HistorySource{Cwd: target.Cwd}, raw)
	}
	return m.runBoundSessionExtension(ctx, target, runtimeID, action, raw)
}

// Use the same identity and operation lock as branching. An idle-only
// extension must not race a new prompt, close or deletion on a managed peer.
func (m *Manager) RunSessionExtension(ctx context.Context, target capri.Target, runtimeID string, action protocol.Extension, raw json.RawMessage) (any, error) {
	if target.SessionID == "" {
		return nil, protocol.ErrInvalid
	}
	id, _, _ := strings.Cut(action.Capability, ".")
	actions := m.registry.Load().extensions[id].sessions
	index := slices.IndexFunc(actions, func(bound protocol.Extension) bool {
		return bound.Name == action.Name && bound.Capability == action.Capability
	})
	if index < 0 {
		return nil, protocol.ErrUnsupported
	}
	return m.runBoundSessionExtension(ctx, target, runtimeID, actions[index], raw)
}

func (m *Manager) runBoundSessionExtension(ctx context.Context, target capri.Target, runtimeID string, action protocol.Extension, raw json.RawMessage) (any, error) {
	if target.SessionID == "" {
		return nil, protocol.ErrInvalid
	}
	if action.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, action.Timeout)
		defer cancel()
	}
	driver, source, release, err := m.historyOwner(ctx, target.SessionID, runtimeID, target.Cwd, action.Idle)
	if err != nil {
		return nil, err
	}
	defer release()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	info := m.runtimeInfo(driver)
	allowedCap := isCatalogCapability(action.Capability) || strings.HasPrefix(action.Capability, info.ID+".")
	if !allowedCap {
		return nil, protocol.ErrUnsupported
	}
	if err := authorizeExtension(info, action.Capability, raw); err != nil {
		return nil, err
	}
	if action.Live {
		// historyOwner holds op. Reopen under that same lock so a manual
		// command can still use the session after idle eviction.
		if current, ok := m.lookup(target.SessionID); ok {
			if err := current.open(ctx); err != nil {
				return nil, err
			}
			current.mu.Lock()
			peer := current.peer
			source = current.record.source(0)
			current.mu.Unlock()
			if action.RunPeer != nil && peer != nil {
				value, err := action.RunPeer(ctx, peer, raw)
				imported, ok := value.(protocol.DiscoveredSession)
				if err != nil || !ok {
					return value, err
				}
				// An import creates a native file. Apply the same ownership,
				// collision, and durable index checks as a file-backed fork.
				if !action.Idle || !action.WorkspaceWrite || imported.ID == source.ID || imported.NativeID == "" || imported.NativeID == source.NativeID ||
					!strings.HasPrefix(imported.ID, info.ID+"_") || strings.ContainsAny(imported.ID, "/\\") {
					return nil, protocol.ErrConflict
				}
				imported.Cwd = source.Cwd
				data := capri.BranchResult{SessionID: imported.ID, RuntimeID: info.ID, Cwd: source.Cwd}
				return m.registerFileBranch(driver, source, &imported, data)
			}
		}
	}
	if action.RunPeer != nil {
		return nil, protocol.ErrNotFound
	}
	result, err := action.Run(ctx, source, raw)
	if err != nil {
		return nil, err
	}
	// A native queued submission starts a real turn. Adopt its user input
	// before asking the runtime to start it, including very short replies.
	if prompt, ok := result.(protocol.Prompt); ok {
		current, found := m.lookup(target.SessionID)
		if !found || !action.Idle || !action.Live || prompt.NativeSubmissionID == "" {
			return nil, protocol.ErrInvalid
		}
		if err := current.startLocked(ctx, prompt); err != nil {
			return nil, err
		}
		return map[string]string{"queuedSubmissionId": prompt.NativeSubmissionID}, nil
	}
	return result, nil
}
