package runtime

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"maps"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AgentsHarness/capri-host/internal/eventbus"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type Config struct {
	HostID, HostName string
	Dir, Preferred   string
	Enabled          map[string]bool
	Bus              *eventbus.EventBus
	Discover         func(string) protocol.Driver
}

type Manager struct {
	bus              *eventbus.EventBus
	dir              string
	registry         atomic.Pointer[driverRegistry]
	refreshMu        sync.Mutex
	previewMu        sync.Mutex
	previewFlights   map[string]*previewFlight
	discover         func(string) protocol.Driver
	preferred        string
	driverCtx        context.Context
	mu               sync.RWMutex
	identity         capri.HostSnapshot
	closed           bool
	stopDrivers      context.CancelFunc
	driverTasks      sync.WaitGroup
	started          map[string]bool
	watchingArchives bool
	sessions         map[string]*session
	archiveMu        sync.Mutex
	libraryMu        sync.RWMutex
	archiveScan      chan struct{}
	archiveAccess    time.Time
	archiveChecked   time.Time
	activityReads    sync.Map // activityKey -> *activityRead
	residents        sync.Map // *session -> public ID, while opening or attached
	idleChanged      chan struct{}
}

// The preferred runtime wins. Otherwise use the first available catalog ID.
// Existing sessions always resolve against their own roster or history index.
func New(cfg Config, drivers ...protocol.Driver) *Manager {
	if cfg.Bus == nil {
		cfg.Bus = eventbus.NewEventBus()
	}
	home, _ := os.UserHomeDir()
	manager := &Manager{bus: cfg.Bus, dir: filepath.Join(cfg.Dir, "sessions"),
		identity: capri.HostSnapshot{ReadySnapshot: capri.ReadySnapshot{HostID: cfg.HostID, HostName: cfg.HostName}, HomeDir: home, PermissionMode: "ask"},
		sessions: make(map[string]*session), idleChanged: make(chan struct{}, 1),
		discover: cfg.Discover, preferred: cfg.Preferred}
	registry := newRegistry(cfg.Preferred, drivers, cfg.Enabled)
	manager.registry.Store(registry)
	manager.sessions = manager.initialSessions(registry, registry.drivers)
	return manager
}

func (manager *Manager) Subscribe() (chan capri.Event, func()) { return manager.bus.Subscribe() }
func (manager *Manager) LastSeq() uint64                       { return manager.bus.LastSeq() }

func (manager *Manager) SetHostName(name string) {
	manager.mu.Lock()
	manager.identity.HostName = name
	manager.mu.Unlock()
	for _, store := range manager.registry.Load().stores {
		if setter, ok := store.(protocol.HostNameSetter); ok {
			setter.SetHostName(name)
		}
	}
}

func (manager *Manager) hostStatus() capri.HostSnapshot {
	manager.mu.RLock()
	defer manager.mu.RUnlock()
	return manager.identity
}

func (manager *Manager) all() []*session { return manager.sessionsFor(nil) }

func (manager *Manager) sessionsFor(registry *driverRegistry) []*session {
	manager.mu.RLock()
	defer manager.mu.RUnlock()
	out := make([]*session, 0, len(manager.sessions))
	for _, current := range manager.sessions {
		if registry != nil && registry.drivers[current.kind] == nil {
			continue
		}
		out = append(out, current)
	}
	return out
}

// A newly created peer can be attached before its record is committed.
// Expose only sessions registered under the same ID, including a restored
// session that is waiting for user input inside Open.
func (manager *Manager) liveSessions(yield func(*session) bool) {
	manager.residents.Range(func(key, value any) bool {
		current := key.(*session)
		if registered, _ := manager.lookup(value.(string)); registered != current {
			return true
		}
		return yield(current)
	})
}

// AgentProcesses returns a fresh PID → runtime name map. Multiple sessions
// may share one process, and some drivers do not run a local process at all.
func (manager *Manager) AgentProcesses() map[int]string {
	agents := make(map[int]string)
	for _, store := range manager.registry.Load().stores {
		if processes, ok := store.(protocol.AgentProcessReporter); ok {
			maps.Copy(agents, processes.AgentProcesses())
		}
	}
	for current := range manager.liveSessions {
		current.mu.Lock()
		peer, ok := current.peer.(protocol.ProcessPeer)
		current.mu.Unlock()
		if ok {
			if pid := peer.AgentPID(); pid > 0 {
				agents[pid] = current.driver.Info().Name
			}
		}
	}
	return agents
}

func (manager *Manager) HostSummary() protocol.HostSummary {
	registry := manager.registry.Load()
	host := manager.hostStatus()
	out := protocol.HostSummary{HostID: host.HostID, HostName: host.HostName, Ready: registry.hasPeerDriver}
	for _, store := range registry.stores {
		s := protocol.Summarize(store)
		out.Ready = out.Ready || s.Ready
		out.Busy = out.Busy || s.Busy
		out.PendingCount += s.PendingCount
		if s.Booting && store.Info().ID == registry.defaultID {
			out.Booting = true
		}
	}
	for current := range manager.liveSessions {
		current.mu.Lock()
		out.PendingCount += len(current.pending)
		out.Busy = out.Busy || current.peer != nil && current.busyLocked()
		current.mu.Unlock()
	}
	return out
}

func (manager *Manager) Snapshot() capri.Status {
	registry := manager.registry.Load()
	host := manager.hostStatus()
	status := capri.Status{HostSnapshot: host}
	counts := map[string]int{}
	var roster []capri.SessionSnapshot
	var pending []capri.PendingReq
	var ready, busy bool
	for _, store := range registry.stores {
		snapshot := store.Snapshot()
		kind := store.Info().ID
		if registry.defaultID == kind {
			status = snapshot
		}
		ready = ready || snapshot.Ready
		busy = busy || snapshot.Busy
		pending = append(pending, snapshot.PendingRequests...)
		for _, row := range snapshot.Roster {
			row.RuntimeID = kind
			roster = append(roster, row.SessionState.Snapshot())
			counts[kind]++
		}
	}
	status.HostID, status.HostName, status.HomeDir = host.HostID, host.HostName, host.HomeDir
	status.Ready, status.Busy = ready, busy
	status.Roster, status.PendingRequests = roster, pending
	status.DefaultRuntimeID = registry.defaultID
	if registry.defaultID == "" {
		status.BootError = "暂无可用的 Agent，请在设置中启用或配置运行时"
	}
	for current := range manager.liveSessions {
		row, pending, resident := current.snapshot()
		// A driver may request input during Open, before its peer is attached.
		status.PendingRequests = append(status.PendingRequests, pending...)
		if !resident {
			continue
		}
		counts[row.RuntimeID]++
		status.Busy = status.Busy || row.Busy
		status.Roster = append(status.Roster, row.Snapshot())
	}
	status.Runtimes = make([]capri.RuntimeInfo, 0, len(registry.all))
	for id, driver := range registry.all {
		if registry.drivers[id] == nil {
			status.Runtimes = append(status.Runtimes, capri.RuntimeInfo{ID: id, Name: driver.Info().Name, CapabilityVersion: capri.CapabilityVersion, Capabilities: map[string]bool{}})
			continue
		}
		info := manager.runtimeInfo(driver)
		info.RunningSessions = counts[info.ID]
		status.Runtimes = append(status.Runtimes, info)
		if _, store := driver.(protocol.SessionStore); !store && info.Available {
			status.Ready = true
			status.BootError = ""
		}
	}
	sort.Slice(status.Runtimes, func(left, right int) bool { return status.Runtimes[left].ID < status.Runtimes[right].ID })
	return status
}

func (manager *Manager) runtimeInfo(driver protocol.Driver) capri.RuntimeInfo {
	info := driver.Info()
	capabilities := make(map[string]bool, len(info.Capabilities))
	if info.Available {
		maps.Copy(capabilities, info.Capabilities)
	}
	if _, store := driver.(protocol.SessionStore); store {
		_, info := driver.(sessionInfo)
		_, stats := driver.(sessionStats)
		_, usage := driver.(sessionUsage)
		_, details := driver.(sessionDetails)
		capabilities[capri.SessionInfo] = info && capabilities[capri.SessionInfo]
		capabilities[capri.SessionStats] = stats && capabilities[capri.SessionStats]
		capabilities[capri.SessionUsage] = usage && capabilities[capri.SessionUsage]
		capabilities[capri.ContextUsageCap] = details && capabilities[capri.ContextUsageCap]
	}
	info.CapabilityVersion = capri.CapabilityVersion
	_, modes := driver.(protocol.ModePreviewer)
	capabilities[capri.SessionModes] = modes && capabilities[capri.Permissions] && capabilities[capri.SessionModes]
	_, preview := driver.(protocol.ModelPreviewer)
	capabilities[capri.ModelCatalogCap] = modelAccess(info)
	capabilities[capri.ModelPreview] = info.Available && preview && capabilities[capri.ModelPreview]
	capabilities[capri.ModelSwitch] = modelAccess(info) && capabilities[capri.ModelSwitch]
	capabilities[capri.ModelPreference] = capabilities[capri.ModelSwitch] && capabilities[capri.ModelPreference]
	capabilities[capri.ReasoningEffort] = capabilities[capri.ModelSwitch] && capabilities[capri.ReasoningEffort]
	capabilities[capri.Compact] = info.Available && capabilities[capri.Compact]
	capabilities[capri.Commands] = info.Available && capabilities[capri.Commands]
	capabilities[capri.ClientResponseCap] = supportsClientResponse(driver, info)
	if info.Available && manager.registry.Load().archives[info.ID] != nil {
		capabilities[capri.SessionArchive] = true
	}
	_, library := driver.(protocol.SessionLibrary)
	_, storeSearch := driver.(protocol.StoreSearch)
	_, storeArchive := driver.(protocol.StoreArchive)
	if capabilities[capri.NativeDirectDelete] {
		_, capabilities[capri.NativeDirectDelete] = driver.(protocol.NativeDeleter)
		if !capabilities[capri.NativeDirectDelete] && storeArchive {
			capabilities[capri.NativeDirectDelete] = true
		}
	}
	if capabilities[capri.NativeHistorySearch] {
		capabilities[capri.NativeHistorySearch] = info.Available && (library || storeSearch)
	}
	if capabilities[capri.SessionPlan] {
		_, capabilities[capri.SessionPlan] = driver.(protocol.PlanReader)
	}
	for _, key := range []string{capri.NativeArchive, capri.NativeDelete} {
		if capabilities[key] {
			capabilities[key] = info.Available && (library || storeArchive)
		}
	}
	setBranchCapabilities(driver, info.Available, capabilities)
	setActivityCapabilities(driver, info.Available, capabilities)
	manager.filterDriverExtensions(driver, info, capabilities)
	setQueueCapabilities(driver, info.Available, capabilities)
	info.Capabilities = capabilities
	return info
}

func uniqueID(kind string) string {
	var bytes [16]byte
	rand.Read(bytes[:])
	return kind + "_" + hex.EncodeToString(bytes[:])
}

func (manager *Manager) CreateSession(ctx context.Context, cfg capri.SessionConfig) (string, error) {
	id, _, err := manager.CreateWithModel(ctx, cfg)
	return id, err
}

func (manager *Manager) CreateWithModel(ctx context.Context, cfg capri.SessionConfig) (string, capri.ModelResult, error) {
	var result capri.ModelResult
	if cfg.RuntimeModel == "" && (cfg.RuntimeContextWindow != 0 || cfg.RuntimeEffort != "" || cfg.RuntimeFast != nil) {
		return "", result, protocol.ErrInvalid
	}
	manager.mu.RLock()
	closed := manager.closed
	manager.mu.RUnlock()
	if closed {
		return "", result, protocol.ErrConflict
	}
	registry := manager.registry.Load()
	kind := cfg.RuntimeID
	if kind == "" {
		kind = registry.defaultID
	}
	driver := registry.drivers[kind]
	if driver == nil || !driver.Info().Available {
		return "", result, fmt.Errorf("%w，运行时 %q 不可用", protocol.ErrUnsupported, kind)
	}
	if cfg.AgentPreset != "" {
		if !driver.Info().Capabilities[capri.AgentPresets] {
			return "", result, unsupported
		}
		if strings.TrimSpace(cfg.AgentPreset) != cfg.AgentPreset {
			return "", result, protocol.ErrInvalid
		}
	}
	if cfg.RuntimeModel != "" && (!modelAccess(driver.Info()) || !driver.Info().Capabilities[capri.ModelSwitch]) {
		return "", result, unsupported
	}
	choice := capri.SetModelRequest{RuntimeID: kind, ModelID: cfg.RuntimeModel, ReasoningEffort: cfg.RuntimeEffort, ContextWindow: cfg.RuntimeContextWindow, Fast: cfg.RuntimeFast}
	if cfg.RuntimeMode != nil {
		if cfg.RuntimeMode.Permission == "" && cfg.RuntimeMode.Plan == nil && cfg.RuntimeMode.AgentPreset == "" {
			return "", result, protocol.ErrInvalid
		}
		if cfg.RuntimeMode.AgentPreset != "" {
			if !manager.runtimeInfo(driver).Capabilities[capri.AgentPresetSwitch] {
				return "", result, unsupported
			}
			if strings.TrimSpace(cfg.RuntimeMode.AgentPreset) != cfg.RuntimeMode.AgentPreset {
				return "", result, protocol.ErrInvalid
			}
		}
		if !manager.runtimeInfo(driver).Capabilities[capri.SessionModes] {
			return "", result, unsupported
		}
	}
	if err := checkSeeds(driver, cfg.MCPServers, cfg.Meta); err != nil {
		return "", result, err
	}
	if store, ok := driver.(protocol.SessionStore); ok {
		openOpts := protocol.OpenOptions{Cwd: cfg.Cwd, AdditionalDirectories: cfg.AdditionalDirectories, MCPServers: cfg.MCPServers, Meta: cfg.Meta}
		if cfg.RuntimeMode != nil {
			openOpts.Permission = cfg.RuntimeMode.Permission
			openOpts.Plan = cfg.RuntimeMode.Plan
			openOpts.AgentPreset = cfg.RuntimeMode.AgentPreset
		}
		peer, opened, err := store.Open(ctx, openOpts, protocol.Sink{})
		if err == nil {
			owner, resolveErr := manager.resolve(opened.NativeID)
			if opened.NativeID == "" || resolveErr != nil || owner.driver.Info().ID != kind {
				return "", result, protocol.ErrConflict
			}
		}
		if err == nil {
			manager.capturePreview(ctx, driver, peer, nil)
		}
		if err != nil || cfg.RuntimeModel == "" {
			return opened.NativeID, result, err
		}
		choice.SessionID = opened.NativeID
		result, err = manager.SelectModel(ctx, choice)
		if err != nil {
			// The native backend already owns the new ID. Return it for recovery,
			// never discard it or silently send using a different selection.
			result.Warning = err.Error()
		}
		return opened.NativeID, result, nil
	}
	cwd, err := filepath.Abs(cfg.Cwd)
	if err != nil {
		return "", result, err
	}
	if info, err := os.Stat(cwd); err != nil || !info.IsDir() {
		return "", result, fmt.Errorf("%w，工作目录不存在", protocol.ErrInvalid)
	}
	now := time.Now().UnixMilli()
	record := Record{ID: uniqueID(kind), Runtime: kind, Cwd: cwd, Created: now, Updated: now}
	if len(cfg.AdditionalDirectories) > 0 && driver.Info().Capabilities[capri.AdditionalDirectories] {
		record.WorkspaceRoots, err = workspaceRoots(cwd, cfg.AdditionalDirectories)
		if err != nil {
			return "", result, err
		}
	}
	if provider, ok := driver.(protocol.RestoredMode); ok && cfg.RuntimeMode != nil {
		mode := provider.RestoredMode(*cfg.RuntimeMode)
		record.Permission, record.Plan, record.AgentPreset = mode.Permission, mode.Plan, mode.AgentPreset
	}
	preset := cfg.AgentPreset
	if preset == "" && cfg.RuntimeMode != nil {
		preset = cfg.RuntimeMode.AgentPreset
	}
	current := manager.sessionFor(registry, record)
	current.op.Lock()
	defer current.endOp()
	if err := current.openWith(ctx, openIntent{agentPreset: preset}); err != nil {
		return "", result, err
	}
	if cfg.RuntimeMode != nil && record.Permission == "" {
		current.mu.Lock()
		peer := current.peer
		current.mu.Unlock()
		if _, err := current.applyModes(ctx, peer, *cfg.RuntimeMode, false); err != nil {
			current.stop()
			return "", result, err
		}
	}
	if choice.ModelID != "" {
		choice.SessionID = record.ID
		current.mu.Lock()
		peer := current.peer
		current.mu.Unlock()
		result, err = selectModel(ctx, peer, current, driver.Info(), choice, false)
		if err != nil {
			current.stop()
			return "", result, err
		}
	}
	current.mu.Lock()
	attached := current.peer
	if source, ok := attached.(protocol.ModeOverrides); ok {
		overrides := source.ModeOverrides()
		if overrides.Permission != "" {
			current.record.Permission = overrides.Permission
		}
		if overrides.Plan != nil {
			current.record.Plan = overrides.Plan
		}
		if overrides.AgentPreset != "" {
			current.record.AgentPreset = overrides.AgentPreset
		}
	}
	current.mu.Unlock()
	manager.capturePreview(ctx, driver, attached, result.Models)
	manager.mu.Lock()
	if manager.closed || manager.sessions[record.ID] != nil || manager.storeClaims(record.ID) {
		manager.mu.Unlock()
		current.stop()
		return "", result, protocol.ErrConflict
	}
	if err := current.save(); err != nil {
		manager.mu.Unlock()
		current.stop()
		return "", result, err
	}
	if archive := registry.archives[kind]; archive != nil {
		current.mu.Lock()
		publicID := archive.ArchiveID(current.record.NativeID)
		current.mu.Unlock()
		if alias := manager.sessions[publicID]; alias != nil {
			alias.mu.Lock()
			if alias.record.NativeReplay && alias.peer == nil && alias.generation == 0 {
				alias.closed = true
				delete(manager.sessions, publicID)
			}
			alias.mu.Unlock()
		}
	}
	manager.sessions[record.ID] = current
	manager.mu.Unlock()
	current.changed()
	return record.ID, result, nil
}

func (manager *Manager) HasSession(id string) bool {
	_, err := manager.resolve(id)
	return err == nil
}

func (manager *Manager) SessionStateOf(id string) *capri.SessionState {
	owner, err := manager.resolve(id)
	if err != nil {
		return nil
	}
	return owner.state()
}

func (current *session) SessionStateOf(_ string) *capri.SessionState {
	state, _, _ := current.snapshot()
	return &state
}

func (manager *Manager) ListSessions(ctx context.Context, options ...capri.ListSessionsOpts) ([]any, string, map[string]any, error) {
	var opts capri.ListSessionsOpts
	if len(options) > 0 {
		opts = options[0]
	}
	if opts.Cursor == "" {
		manager.refreshArchives(ctx)
	}
	rows, cursor, meta, err := manager.storeList(ctx, opts)
	if opts.Cursor != "" {
		return rows, cursor, meta, err
	}
	counts := make(map[string]censusView)
	extra := manager.listWithCensus(opts.Cwd, counts)
	if err != nil && len(extra) == 0 && len(rows) == 0 {
		return nil, "", nil, err
	}
	merged := make([]any, 0, len(rows)+len(extra))
	for _, state := range extra {
		row := map[string]any{
			"sessionId": state.SessionID, "runtimeId": state.RuntimeID, "title": state.Title,
			"cwd": state.Cwd, "updatedAt": state.UpdatedAt,
			"currentModelId": state.CurrentModelID, "reasoningEffort": state.ReasoningEffort,
			"status": map[string]any{"state": state.State(), "busy": state.Busy,
				"awaitingInput": state.AwaitingInput, "lastActiveAt": state.LastActiveAt},
		}
		if state.Context != nil {
			row["contextUsed"], row["contextSize"] = state.Context.Used, state.Context.Size
		}
		if state.StallID != "" {
			row["stallId"] = state.StallID
		}
		if view, ok := counts[state.SessionID]; ok {
			view.writeTo(row)
		}
		merged = append(merged, row)
	}
	return append(merged, rows...), cursor, meta, nil
}

func (manager *Manager) list(cwd string) []capri.SessionState {
	return manager.listWithCensus(cwd, nil)
}

func (manager *Manager) listWithCensus(cwd string, counts map[string]censusView) []capri.SessionState {
	sessions := manager.sessionsFor(manager.registry.Load())
	var rows []capri.SessionState
	if cwd == "" {
		rows = make([]capri.SessionState, 0, len(sessions))
	}
	for _, current := range sessions {
		current.mu.Lock()
		if cwd == "" || current.record.Cwd == cwd {
			rows = append(rows, current.stateLocked())
			if counts != nil && current.taskRegistry != nil {
				counts[current.record.ID] = current.census.view()
			}
		}
		current.mu.Unlock()
	}
	sort.Slice(rows, func(left, right int) bool { return rows[left].LastActiveAt > rows[right].LastActiveAt })
	return rows
}

var missing = protocol.ErrNotFound
var unsupported = protocol.ErrUnsupported

func (manager *Manager) LoadSession(ctx context.Context, id, cwd string, meta ...map[string]any) (map[string]any, error) {
	return manager.restoreSession(ctx, id, cwd, false, meta...)
}

func (manager *Manager) ResumeSession(ctx context.Context, id, cwd string, meta ...map[string]any) (map[string]any, error) {
	return manager.restoreSession(ctx, id, cwd, true, meta...)
}

func (manager *Manager) restoreSession(ctx context.Context, id, cwd string, resume bool, meta ...map[string]any) (map[string]any, error) {
	manager.discoverArchiveID(ctx, id)
	owner, err := manager.owner(id, true)
	if err != nil {
		return nil, err
	}
	if err := checkSeeds(owner.driver, nil, meta...); err != nil {
		return nil, err
	}
	load := owner.records.LoadSession
	if resume {
		load = owner.records.ResumeSession
	}
	result, err := load(ctx, id, cwd, meta...)
	if err == nil && result != nil {
		// Normal resume only reads history. An explicit retry must check the
		// writer even when the runtime defers its model and mode requests.
		if resume && owner.current != nil && len(meta) > 0 && meta[0]["capriRetryWriter"] == true {
			_, release, err := owner.acquire(ctx)
			if err != nil {
				return nil, err
			}
			release()
		}
		result["runtimeId"] = owner.driver.Info().ID
	}
	return result, err
}

func (current *session) ResumeSession(ctx context.Context, id, cwd string, meta ...map[string]any) (map[string]any, error) {
	return current.LoadSession(ctx, id, cwd, meta...)
}

func (current *session) LoadSession(ctx context.Context, id, cwd string, _ ...map[string]any) (map[string]any, error) {
	current.mu.Lock()
	defer current.mu.Unlock()
	if current.closed || cwd != "" && !protocol.SameWorkspace(cwd, current.record.Cwd) {
		return nil, protocol.ErrNotFound
	}
	if current.indexPending {
		if err := current.saveLocked(); err != nil {
			return nil, fmt.Errorf("%w，子会话 %s 的索引仍无法写入：%v", protocol.ErrConflict, id, err)
		}
	}
	if current.peer != nil {
		current.lastUse = time.Now()
	}
	var models capri.ModelCatalog
	var mode capri.ModePatch
	if provider, ok := current.driver.(protocol.SessionControls); ok && current.record.NativeID != "" {
		source := current.record.source(0)
		current.mu.Unlock()
		models, mode = provider.RestoreControls(ctx, source)
		current.mu.Lock()
		if current.closed || current.record.NativeID != source.NativeID {
			return nil, protocol.ErrConflict
		}
	}
	result := map[string]any{"busy": current.active != nil || !current.compactAt.IsZero(),
		"compacting": current.manual != nil && !current.compactAt.IsZero(), "runtimeId": current.record.Runtime}
	// Only a resident peer can resume a prediction without opening an archive writer.
	if current.peer != nil && current.active == nil && current.predictionTurn != "" {
		result["predictionTurnId"] = current.predictionTurn
	}
	// Restoring the caption from the index must not open an idle peer. The
	// session's live catalog is fetched separately when controls are ready.
	if models.CurrentModelID != "" {
		result["models"] = models
	} else if current.record.Model != "" {
		result["models"] = map[string]any{"currentModelId": current.record.Model, "reasoningEffort": current.record.Effort}
	}
	if mode.Permission != "" || mode.AgentPreset != "" {
		if restored := current.restoredModeLocked(); restored != nil {
			if mode.Permission == "" {
				mode.Permission = restored.Permission
			}
			if mode.Plan == nil {
				mode.Plan = restored.Plan
			}
			if mode.AgentPreset == "" {
				mode.AgentPreset = restored.AgentPreset
			}
		}
		result["modes"] = &mode
	} else if restored := current.restoredModeLocked(); restored != nil {
		result["modes"] = restored
	}
	return result, nil
}

func (manager *Manager) CloseSession(ctx context.Context, id string) (map[string]any, error) {
	owner, err := manager.resolve(id)
	if err != nil {
		return nil, err
	}
	return owner.records.CloseSession(ctx, id)
}

func (current *session) CloseSession(ctx context.Context, _ string) (map[string]any, error) {
	if state, _, _ := current.snapshot(); state.Compacting {
		return nil, protocol.ErrBusy
	}
	if err := current.op.LockContext(ctx); err != nil {
		return nil, err
	}
	defer current.op.Unlock()
	if state, _, _ := current.snapshot(); state.Busy || state.AwaitingInput {
		return nil, protocol.ErrBusy
	}
	current.stop()
	return map[string]any{}, nil
}

// StartDrivers is separate from registration: inspecting a catalog or
// mounting HTTP routes must never launch agent processes.
func (manager *Manager) StartDrivers(ctx context.Context) {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if manager.closed || manager.stopDrivers != nil || ctx.Err() != nil {
		return
	}
	manager.driverCtx, manager.stopDrivers = context.WithCancel(ctx)
	manager.started = make(map[string]bool)
	registry := manager.registry.Load()
	manager.startDriversLocked(registry.drivers, len(registry.archives) > 0)
}

func (manager *Manager) startDriversLocked(drivers map[string]protocol.Driver, startArchives bool) {
	ctx := manager.driverCtx
	if ctx == nil || ctx.Err() != nil {
		return
	}
	if startArchives && !manager.watchingArchives {
		manager.watchingArchives = true
		manager.driverTasks.Go(func() { manager.watchArchives(ctx) })
	}
	for kind, driver := range drivers {
		if manager.started[kind] || !driver.Info().Available {
			continue
		}
		manager.started[kind] = true
		if active, ok := driver.(protocol.ActiveArchive); ok {
			if changes := active.ArchiveChanges(); changes != nil {
				manager.driverTasks.Go(func() { manager.watchArchiveChanges(ctx, kind, active, changes) })
			}
		}
		if worker, ok := driver.(protocol.BackgroundDriver); ok {
			manager.driverTasks.Go(func() { worker.RunBackground(ctx) })
		}
	}
}

func (manager *Manager) Shutdown() {
	manager.mu.Lock()
	if manager.closed {
		manager.mu.Unlock()
		return
	}
	manager.closed = true
	stop := manager.stopDrivers
	manager.mu.Unlock()
	if stop != nil {
		stop()
	}
	manager.driverTasks.Wait()
	var group sync.WaitGroup
	for _, current := range manager.all() {
		group.Go(func() {
			current.mu.Lock()
			current.closed = true
			if current.manual != nil {
				current.manual.cancel()
			}
			current.mu.Unlock()
			current.op.Lock()
			defer current.op.Unlock()
			current.stop()
		})
	}
	for _, driver := range manager.registry.Load().all {
		if !driver.Info().Available {
			continue
		}
		if archive, ok := driver.(protocol.SessionArchive); ok {
			group.Go(archive.CloseArchive)
		}
		if store, ok := driver.(protocol.SessionStore); ok {
			store.Shutdown()
		}
	}
	group.Wait()
}

func (manager *Manager) initialSessions(registry *driverRegistry, drivers map[string]protocol.Driver) map[string]*session {
	sessions := make(map[string]*session)
	for kind, driver := range drivers {
		native, ok := driver.(protocol.NativeHistory)
		if _, store := driver.(protocol.SessionStore); store || !ok || !driver.Info().Available {
			continue
		}
		for _, source := range native.Discover() {
			if !strings.HasPrefix(source.ID, kind+"_") || filepath.Base(source.ID) != source.ID {
				continue
			}
			record := Record{ID: source.ID, Runtime: kind, NativeID: source.NativeID, Cwd: protocol.NormalizePath(source.Cwd), File: source.File,
				StatsBytes: source.Limit, Persisted: true, Title: source.Title, Created: source.Created, Updated: source.Updated}
			if _, err := os.Stat(filepath.Join(manager.dir, record.ID+".hidden")); !errors.Is(err, os.ErrNotExist) {
				continue
			}
			if sessions[record.ID] == nil {
				sessions[record.ID] = manager.sessionFor(registry, record)
			}
		}
	}
	entries, err := os.ReadDir(manager.dir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Printf("读取会话目录失败 %v", err)
	}
	for _, entry := range entries {
		if entry.Type().IsRegular() && strings.HasSuffix(entry.Name(), ".json") {
			record, err := readRecord(filepath.Join(manager.dir, entry.Name()))
			driver := drivers[record.Runtime]
			if _, store := driver.(protocol.SessionStore); store || err != nil || record.ID+".json" != entry.Name() || !strings.HasPrefix(record.ID, record.Runtime+"_") || driver == nil {
				continue
			}
			record.Cwd = protocol.NormalizePath(record.Cwd)
			// Reuse discovery when possible. Sessions created outside the
			// configured discovery directory are known by their exact path.
			if metadata, ok := driver.(protocol.NativeMetadata); ok {
				if found := sessions[record.ID]; found != nil && found.record.File == record.File && found.record.NativeID == record.NativeID {
					record.applyNative(found.record.Title, found.record.Updated, found.record.StatsBytes)
				} else if source, err := metadata.Describe(record.source(0)); err == nil {
					record.applyNative(source.Title, source.Updated, source.Limit)
				} else if record.Persisted || !errors.Is(err, os.ErrNotExist) {
					continue
				}
			}
			sessions[record.ID] = manager.sessionFor(registry, record)
		}
	}
	return sessions
}
