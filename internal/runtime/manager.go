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
	"time"

	"github.com/AgentsHarness/capri-host/internal/eventbus"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type Config struct {
	HostID, HostName string
	Dir, Preferred   string
	Bus              *eventbus.EventBus
	ProjectHistory   func(*capri.UpdatesPage, capri.SessionUpdatesOpts)
}

type Manager struct {
	bus            *eventbus.EventBus
	projectHistory func(*capri.UpdatesPage, capri.SessionUpdatesOpts)
	dir            string
	defaultID      string
	drivers        map[string]protocol.Driver
	native         NativeBackend
	mu             sync.RWMutex
	identity       capri.Status
	closed         bool
	sessions       map[string]*session
	activityReads  sync.Map // activityKey -> *activityRead
	legacyQueues   sync.Map // driver ID -> observed HostQueue peer
	residents      sync.Map // *session -> struct{}, only while a peer is attached
	idleChanged    chan struct{}
}

// Registration order breaks ties between available drivers. The optional
// native backend shares the same bus, but keeps its original session IDs.
func New(cfg Config, drivers ...protocol.Driver) *Manager {
	if cfg.Bus == nil {
		cfg.Bus = eventbus.NewEventBus()
	}
	home, _ := os.UserHomeDir()
	manager := &Manager{bus: cfg.Bus, projectHistory: cfg.ProjectHistory, dir: filepath.Join(cfg.Dir, "sessions"),
		identity: capri.Status{HostID: cfg.HostID, HostName: cfg.HostName, HomeDir: home, PermissionMode: "ask"},
		drivers:  make(map[string]protocol.Driver), sessions: make(map[string]*session),
		idleChanged: make(chan struct{}, 1)}
	for _, driver := range drivers {
		info := driver.Info()
		if info.ID == "" || strings.ContainsAny(info.ID, `/\`) || manager.drivers[info.ID] != nil {
			panic("invalid or duplicate runtime ID: " + info.ID)
		}
		manager.drivers[info.ID] = driver
		if !info.Available {
			continue
		}
		if native, ok := driver.(NativeBackend); ok {
			if manager.native != nil {
				panic("multiple native session backends")
			}
			manager.native = native
		}
		if info.ID == cfg.Preferred || manager.defaultID == "" {
			manager.defaultID = info.ID
		}
	}
	for _, driver := range drivers {
		native, ok := driver.(protocol.NativeHistory)
		if !ok || !driver.Info().Available {
			continue
		}
		for _, source := range native.Discover() {
			if !strings.HasPrefix(source.ID, driver.Info().ID+"_") || filepath.Base(source.ID) != source.ID {
				continue
			}
			record := Record{ID: source.ID, Runtime: driver.Info().ID, NativeID: source.NativeID, Cwd: source.Cwd, File: source.File,
				StatsBytes: source.Limit, Persisted: true, Title: source.Title, Created: source.Created, Updated: source.Updated}
			if _, err := os.Stat(filepath.Join(manager.dir, record.ID+".hidden")); !errors.Is(err, os.ErrNotExist) {
				continue
			}
			if manager.sessions[record.ID] == nil {
				manager.sessions[record.ID] = manager.newSession(record)
			}
		}
	}
	manager.restore()
	return manager
}

func (manager *Manager) Subscribe() (chan capri.Event, func()) { return manager.bus.Subscribe() }
func (manager *Manager) LastSeq() uint64                       { return manager.bus.LastSeq() }

func (manager *Manager) SetHostName(name string) {
	manager.mu.Lock()
	manager.identity.HostName = name
	manager.mu.Unlock()
	if manager.native != nil {
		manager.native.SetHostName(name)
	}
}

func (manager *Manager) hostStatus() capri.Status {
	manager.mu.RLock()
	defer manager.mu.RUnlock()
	return manager.identity
}

func (manager *Manager) RequireSession() bool {
	for _, driver := range manager.drivers {
		if _, native := driver.(NativeBackend); !native && driver.Info().Available {
			return true
		}
	}
	return manager.native == nil
}

// ManagedSession also reserves IDs of deleted sessions so late requests
// cannot fall through to another provider.
func (manager *Manager) ManagedSession(id string) bool {
	_, managed := manager.lookup(id)
	return managed
}

// NativeInfo binds private requests to the installed backend, never to a
// client-supplied runtime or the current default driver.
func (manager *Manager) NativeInfo() capri.RuntimeInfo {
	if manager.native == nil {
		return capri.RuntimeInfo{}
	}
	return manager.native.Info()
}

// Billing is an extension of the native provider. Legacy clients may omit
// the target to use that provider's active session.
func (manager *Manager) BillingAllowed(id string) bool {
	if manager.native == nil {
		return false
	}
	info := manager.native.Info()
	if !info.Available || !capri.NativeExtensionAllowed(info.Capabilities, capri.GrokBilling) {
		return false
	}
	return id == "" || (!manager.ManagedSession(id) && manager.native.SessionStateOf(id) != nil)
}

func (manager *Manager) all() []*session {
	manager.mu.RLock()
	defer manager.mu.RUnlock()
	out := make([]*session, 0, len(manager.sessions))
	for _, current := range manager.sessions {
		out = append(out, current)
	}
	return out
}

func (manager *Manager) lookup(id string) (*session, bool) {
	manager.mu.RLock()
	defer manager.mu.RUnlock()
	if current := manager.sessions[id]; current != nil {
		return current, true
	}
	if manager.native == nil {
		return nil, true
	}
	for kind, driver := range manager.drivers {
		if _, native := driver.(NativeBackend); native {
			continue
		}
		if strings.HasPrefix(id, kind+"_") && len(id) == len(kind)+33 {
			if _, err := hex.DecodeString(id[len(kind)+1:]); err != nil {
				continue
			}
			return nil, true
		}
	}
	return nil, false
}

// AgentProcesses returns a fresh PID → runtime name map. Multiple sessions
// may share one process, and some drivers do not run a local process at all.
func (manager *Manager) AgentProcesses() map[int]string {
	agents := make(map[int]string)
	if manager.native != nil {
		maps.Copy(agents, manager.native.AgentProcesses())
	}
	for _, current := range manager.all() {
		current.mu.Lock()
		peer, ok := current.peer.(interface{ AgentPID() int })
		kind := current.record.Runtime
		current.mu.Unlock()
		if ok {
			if pid := peer.AgentPID(); pid > 0 {
				agents[pid] = manager.drivers[kind].Info().Name
			}
		}
	}
	return agents
}

func (manager *Manager) Snapshot() capri.Status {
	host := manager.hostStatus()
	status := host
	if manager.native != nil {
		status = manager.native.Snapshot()
		nativeID := manager.native.Info().ID
		for i := range status.Roster {
			status.Roster[i].RuntimeID = nativeID
		}
		status.HostID, status.HostName, status.HomeDir = host.HostID, host.HostName, host.HomeDir
		if manager.defaultID != nativeID {
			status.SessionID, status.Cwd = "", ""
			status.AgentInfo, status.Models, status.Modes, status.ConfigOptions = nil, nil, nil, nil
		}
	}
	status.DefaultRuntimeID = manager.defaultID
	if manager.defaultID == "" {
		status.BootError = "未找到可用的 Agent，请配置运行时路径"
	}
	counts := map[string]int{}
	if manager.native != nil {
		counts[manager.native.Info().ID] = len(status.Roster)
	}
	for _, current := range manager.all() {
		row, pending, resident := current.snapshot()
		// A driver may request input during Open, before its peer is attached.
		status.PendingRequests = append(status.PendingRequests, pending...)
		if !resident {
			continue
		}
		counts[row.RuntimeID]++
		status.Busy = status.Busy || row.Busy
		status.Roster = append(status.Roster, row)
	}
	status.Runtimes = make([]capri.RuntimeInfo, 0, len(manager.drivers))
	for _, driver := range manager.drivers {
		info := driver.Info()
		capabilities := map[string]bool{capri.SessionInfo: true, capri.SessionStats: true}
		maps.Copy(capabilities, info.Capabilities)
		info.CapabilityVersion = capri.CapabilityVersion
		_, preview := driver.(protocol.ModelPreviewer)
		capabilities[capri.ModelCatalogCap] = modelAccess(info)
		capabilities[capri.ModelPreview] = info.Available && preview && capabilities[capri.ModelPreview]
		capabilities[capri.ModelSwitch] = modelAccess(info) && capabilities[capri.ModelSwitch]
		capabilities[capri.ModelPreference] = capabilities[capri.ModelSwitch] && capabilities[capri.ModelPreference]
		capabilities[capri.ReasoningEffort] = capabilities[capri.ModelSwitch] && capabilities[capri.ReasoningEffort]
		capabilities[capri.Compact] = info.Available && capabilities[capri.Compact]
		capabilities[capri.Commands] = info.Available && capabilities[capri.Commands]
		capabilities[capri.ClientResponseCap] = clientResponseEnabled(info)
		_, native := driver.(NativeBackend)
		capabilities[capri.Billing] = native && info.Available && capabilities[capri.Billing]
		// Only the native backend has a binding to the in-process private API.
		for key := range capabilities {
			if strings.HasPrefix(key, "grok.") || key == capri.HostGoal || key == capri.HostGoalManage {
				capabilities[key] = native && info.Available && capri.NativeExtensionAllowed(info.Capabilities, key)
			}
		}
		if !native || !info.Available {
			capabilities[capri.GrokExtensions] = false
		}
		capabilities[capri.Billing] = capabilities[capri.Billing] && capabilities[capri.GrokBilling]
		setBranchCapabilities(driver, info.Available, capabilities)
		setActivityCapabilities(driver, info.Available, capabilities)
		if _, known := manager.legacyQueues.Load(info.ID); known {
			legacyQueueDefaults(capabilities)
		}
		setQueueCapabilities(info.Available, native, capabilities)
		info.Capabilities = capabilities
		info.RunningSessions = counts[info.ID]
		status.Runtimes = append(status.Runtimes, info)
		if _, native := driver.(NativeBackend); !native && info.Available {
			status.Ready = true
			status.BootError = ""
		}
	}
	sort.Slice(status.Runtimes, func(left, right int) bool { return status.Runtimes[left].ID < status.Runtimes[right].ID })
	return status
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
	if cfg.RuntimeModel == "" && (cfg.RuntimeContextWindow != 0 || cfg.RuntimeEffort != "") {
		return "", result, protocol.ErrInvalid
	}
	manager.mu.RLock()
	closed := manager.closed
	manager.mu.RUnlock()
	if closed {
		return "", result, protocol.ErrConflict
	}
	kind := cfg.RuntimeID
	if kind == "" {
		kind = manager.defaultID
	}
	driver := manager.drivers[kind]
	if driver == nil || !driver.Info().Available {
		return "", result, fmt.Errorf("%w，运行时 %q 不可用", protocol.ErrUnsupported, kind)
	}
	if cfg.RuntimeModel != "" && (!modelAccess(driver.Info()) || !driver.Info().Capabilities[capri.ModelSwitch]) {
		return "", result, unsupported
	}
	choice := capri.SetModelRequest{RuntimeID: kind, ModelID: cfg.RuntimeModel, ReasoningEffort: cfg.RuntimeEffort, ContextWindow: cfg.RuntimeContextWindow}
	if native, ok := driver.(NativeBackend); ok {
		caps := native.Info().Capabilities
		if len(cfg.MCPServers) > 0 && !capri.NativeExtensionAllowed(caps, capri.GrokMcpManage) || !allowNativeSeeds(caps, cfg.Meta) {
			return "", result, unsupported
		}
		_, opened, err := native.Open(ctx, protocol.OpenOptions{Cwd: cfg.Cwd, AdditionalDirectories: cfg.AdditionalDirectories, MCPServers: cfg.MCPServers, Meta: cfg.Meta}, protocol.Sink{})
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
	current := manager.newSession(record)
	current.op.Lock()
	defer current.endOp()
	if err := current.open(ctx); err != nil {
		return "", result, err
	}
	if choice.ModelID != "" {
		choice.SessionID = record.ID
		result, err = current.selectModel(ctx, driver.Info(), choice, false)
		if err != nil {
			current.stop()
			return "", result, err
		}
	}
	manager.mu.Lock()
	if manager.closed || manager.sessions[record.ID] != nil || manager.native != nil && manager.native.HasSession(record.ID) {
		manager.mu.Unlock()
		current.stop()
		return "", result, protocol.ErrConflict
	}
	if err := current.save(); err != nil {
		manager.mu.Unlock()
		current.stop()
		return "", result, err
	}
	manager.sessions[record.ID] = current
	manager.mu.Unlock()
	current.changed()
	return record.ID, result, nil
}

func (manager *Manager) HasSession(id string) bool {
	if current, managed := manager.lookup(id); managed {
		return current != nil
	}
	return manager.native.HasSession(id)
}

func (manager *Manager) SessionStateOf(id string) *capri.SessionState {
	if current, managed := manager.lookup(id); managed {
		if current == nil {
			return nil
		}
		state, _, _ := current.snapshot()
		return &state
	}
	state := manager.native.SessionStateOf(id)
	if state != nil {
		state.RuntimeID = manager.native.Info().ID
	}
	return state
}

func (manager *Manager) ListSessions(ctx context.Context, options ...capri.ListSessionsOpts) ([]any, string, map[string]any, error) {
	var rows []any
	var cursor string
	var meta map[string]any
	var err error
	if manager.native != nil {
		rows, cursor, meta, err = manager.native.ListSessions(ctx, options...)
		nativeID := manager.native.Info().ID
		for _, raw := range rows {
			if row, ok := raw.(map[string]any); ok && row != nil {
				row["runtimeId"] = nativeID
			}
		}
	}
	var opts capri.ListSessionsOpts
	if len(options) > 0 {
		opts = options[0]
	}
	if opts.Cursor != "" {
		return rows, cursor, meta, err
	}
	extra := manager.list(opts.Cwd)
	if err != nil && len(extra) == 0 && manager.native != nil && manager.defaultID == manager.native.Info().ID {
		return nil, "", nil, err
	}
	merged := make([]any, 0, len(rows)+len(extra))
	for _, state := range extra {
		row := map[string]any{
			"sessionId": state.SessionID, "runtimeId": state.RuntimeID, "title": state.Title,
			"cwd": state.Cwd, "updatedAt": state.UpdatedAt, "reasoningEffort": state.ReasoningEffort,
			"status": map[string]any{"state": state.State(), "busy": state.Busy,
				"awaitingInput": state.AwaitingInput, "lastActiveAt": state.LastActiveAt},
		}
		if state.Context != nil {
			row["contextUsed"], row["contextSize"] = state.Context.Used, state.Context.Size
		}
		merged = append(merged, row)
	}
	return append(merged, rows...), cursor, meta, nil
}

func (manager *Manager) list(cwd string) []capri.SessionState {
	var rows []capri.SessionState
	for _, current := range manager.all() {
		state, _, _ := current.snapshot()
		if cwd == "" || state.Cwd == cwd {
			rows = append(rows, state)
		}
	}
	sort.Slice(rows, func(left, right int) bool { return rows[left].LastActiveAt > rows[right].LastActiveAt })
	return rows
}

var missing = protocol.ErrNotFound
var unsupported = protocol.ErrUnsupported

func (manager *Manager) LoadSession(ctx context.Context, id, cwd string, meta ...map[string]any) (map[string]any, error) {
	current, managed := manager.lookup(id)
	if !managed {
		if manager.native == nil || !allowNativeSeeds(manager.native.Info().Capabilities, meta...) {
			return nil, unsupported
		}
		result, err := manager.native.LoadSession(ctx, id, cwd, meta...)
		if err == nil && result != nil {
			result["runtimeId"] = manager.native.Info().ID
		}
		return result, err
	}
	if current == nil {
		return nil, missing
	}
	current.mu.Lock()
	defer current.mu.Unlock()
	if current.closed || cwd != "" && filepath.Clean(cwd) != current.record.Cwd {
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
	return map[string]any{"busy": current.active != nil || !current.compactAt.IsZero(), "compacting": current.manual != nil && !current.compactAt.IsZero(), "runtimeId": current.record.Runtime}, nil
}

func (manager *Manager) ResumeSession(ctx context.Context, id, cwd string, meta ...map[string]any) (map[string]any, error) {
	if _, managed := manager.lookup(id); managed {
		return manager.LoadSession(ctx, id, cwd, meta...)
	}
	if manager.native == nil || !allowNativeSeeds(manager.native.Info().Capabilities, meta...) {
		return nil, unsupported
	}
	result, err := manager.native.ResumeSession(ctx, id, cwd, meta...)
	if err == nil && result != nil {
		result["runtimeId"] = manager.native.Info().ID
	}
	return result, err
}

func (manager *Manager) CloseSession(ctx context.Context, id string) (map[string]any, error) {
	current, managed := manager.lookup(id)
	if !managed {
		return manager.native.CloseSession(ctx, id)
	}
	if current == nil {
		return nil, missing
	}
	if state, _, _ := current.snapshot(); state.Compacting {
		return nil, protocol.ErrBusy
	}
	current.op.Lock()
	defer current.op.Unlock()
	if state, _, _ := current.snapshot(); state.Busy || state.AwaitingInput {
		return nil, protocol.ErrBusy
	}
	current.stop()
	return map[string]any{}, nil
}

func (manager *Manager) Shutdown() {
	manager.mu.Lock()
	if manager.closed {
		manager.mu.Unlock()
		return
	}
	manager.closed = true
	manager.mu.Unlock()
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
	if manager.native != nil {
		manager.native.Shutdown()
	}
	group.Wait()
}

func (manager *Manager) restore() {
	entries, err := os.ReadDir(manager.dir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Printf("读取会话目录失败 %v", err)
	}
	for _, entry := range entries {
		if entry.Type().IsRegular() && strings.HasSuffix(entry.Name(), ".json") {
			record, err := readRecord(filepath.Join(manager.dir, entry.Name()))
			if err != nil || record.ID+".json" != entry.Name() || !strings.HasPrefix(record.ID, record.Runtime+"_") || manager.drivers[record.Runtime] == nil {
				continue
			}
			// Reuse discovery when possible. Sessions created outside the
			// configured discovery directory are known by their exact path.
			if metadata, ok := manager.drivers[record.Runtime].(protocol.NativeMetadata); ok {
				if found := manager.sessions[record.ID]; found != nil && found.record.File == record.File && found.record.NativeID == record.NativeID {
					record.applyNative(found.record.Title, found.record.Updated, found.record.StatsBytes)
				} else if source, err := metadata.Describe(record.source(0)); err == nil {
					record.applyNative(source.Title, source.Updated, source.Limit)
				} else if record.Persisted || !errors.Is(err, os.ErrNotExist) {
					continue
				}
			}
			manager.sessions[record.ID] = manager.newSession(record)
		}
	}
}
