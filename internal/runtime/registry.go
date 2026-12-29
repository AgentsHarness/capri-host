package runtime

import (
	"maps"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type driverRegistry struct {
	// Keep the adapter and its launch path while disabled. Only enabled drivers
	// participate in dispatch, archive discovery and automatic selection.
	all            map[string]protocol.Driver
	enabled        map[string]bool
	defaultID      string
	hasPeerDriver  bool // an available runtime that can open a peer on demand
	taskRegistries map[string]protocol.TaskRegistry
	hostQueues     map[string]bool
	drivers        map[string]protocol.Driver
	stores         []protocol.SessionStore
	opaque         protocol.OpaqueSessionStore
	extensions     map[string]extensionSet
	archives       map[string]protocol.SessionArchive
}

func newRegistry(preference string, drivers []protocol.Driver, enabled map[string]bool) *driverRegistry {
	registry := &driverRegistry{
		all: make(map[string]protocol.Driver), enabled: maps.Clone(enabled),
		taskRegistries: make(map[string]protocol.TaskRegistry),
		hostQueues:     make(map[string]bool),
		drivers:        make(map[string]protocol.Driver),
		archives:       make(map[string]protocol.SessionArchive),
		extensions:     make(map[string]extensionSet),
	}
	for _, driver := range drivers {
		info := driver.Info()
		if info.ID == "" || strings.ContainsAny(info.ID, `/\`) || registry.all[info.ID] != nil {
			panic("invalid or duplicate runtime ID: " + info.ID)
		}
		registry.all[info.ID] = driver
		registry.registerExtensions(driver)
		if on, set := enabled[info.ID]; set && !on {
			continue
		}
		registry.drivers[info.ID] = driver
		if !info.Available {
			continue
		}
		if archive, ok := driver.(protocol.SessionArchive); ok {
			registry.archives[info.ID] = archive
		}
		if store, ok := driver.(protocol.SessionStore); ok {
			registry.stores = append(registry.stores, store)
			if opaque, ok := store.(protocol.OpaqueSessionStore); ok {
				if registry.opaque != nil {
					panic("multiple opaque session ID handlers")
				}
				registry.opaque = opaque
			}
		} else {
			registry.hasPeerDriver = true
			if tasks, ok := driver.(protocol.TaskRegistry); ok && info.Capabilities[capri.TaskList] {
				registry.taskRegistries[info.ID] = tasks
			}
			// Queue ownership is shared by every indexed record of this driver.
			registry.hostQueues[info.ID] = usesHostQueue(info.Capabilities)
		}
		if registry.defaultID == "" || info.ID < registry.defaultID {
			registry.defaultID = info.ID
		}
	}
	if preferred := registry.drivers[preference]; preferred != nil && preferred.Info().Available {
		registry.defaultID = preference
	}
	return registry
}

func (manager *Manager) RefreshRuntimes() {
	manager.refreshMu.Lock()
	defer manager.refreshMu.Unlock()
	manager.refreshLocked(manager.preferred, nil, manager.registry.Load().enabled)
}

type executableDriver interface {
	Executable() string
	SetExecutable(string) bool
}

func (manager *Manager) RuntimeExecutable(id string) string {
	driver := manager.registry.Load().drivers[id]
	if active, ok := driver.(executableDriver); ok && driver.Info().Available {
		return active.Executable()
	}
	return ""
}

func (manager *Manager) RuntimeInstalled() map[string]bool {
	installed := make(map[string]bool)
	for id, driver := range manager.registry.Load().all {
		installed[id] = driver.Info().Available
	}
	return installed
}

func (manager *Manager) RuntimeBusy(id string) bool {
	driver := manager.registry.Load().drivers[id]
	if driver == nil || !driver.Info().Available {
		return false
	}
	if probe, ok := driver.(protocol.UpdateIdleProber); ok {
		return !probe.IdleForUpdate()
	}
	if store, ok := driver.(protocol.SessionStore); ok {
		state := protocol.Summarize(store)
		return state.Busy || state.Booting || state.PendingCount > 0
	}
	busy := false
	manager.residents.Range(func(key, _ any) bool {
		current := key.(*session)
		if current.kind != id {
			return true
		}
		if !current.op.TryLock() {
			busy = true
			return false
		}
		current.mu.Lock()
		busy = !current.noWorkLocked()
		current.mu.Unlock()
		current.op.Unlock()
		return !busy
	})
	return busy
}

func (manager *Manager) ConfigureRuntimes(preferred string, paths map[string]string, enabled map[string]bool) bool {
	manager.refreshMu.Lock()
	defer manager.refreshMu.Unlock()
	return manager.refreshLocked(preferred, paths, enabled)
}

// A nil paths map is a manual discovery pass. Saving settings only probes the
// edited commands and preserves live peers, shared processes and their workers.
func (manager *Manager) refreshLocked(preferred string, paths map[string]string, enabled map[string]bool) bool {
	applied := true
	previous := manager.registry.Load()
	discovered := make(map[string]protocol.Driver)
	for id, driver := range previous.all {
		path, edited := paths[id]
		on, configured := enabled[id]
		activating := previous.drivers[id] == nil && (!configured || on)
		if paths != nil && !edited && !activating {
			continue
		}
		if driver.Info().Available {
			setter, ok := driver.(executableDriver)
			if edited && (!ok || !setter.SetExecutable(path)) {
				applied = false
			}
			continue
		}
		var candidate protocol.Driver
		if manager.discover != nil {
			candidate = manager.discover(id)
		}
		if candidate != nil {
			if info := candidate.Info(); info.ID == id && info.Available {
				discovered[id] = candidate
				continue
			}
		}
		if path != "" {
			applied = false
		}
	}
	if len(discovered) == 0 && preferred == manager.preferred && maps.Equal(enabled, previous.enabled) {
		return applied
	}
	drivers := make([]protocol.Driver, 0, len(previous.all))
	for id, driver := range previous.all {
		if discovered[id] != nil {
			driver = discovered[id]
		}
		drivers = append(drivers, driver)
	}
	next := newRegistry(preferred, drivers, enabled)
	added := make(map[string]protocol.Driver)
	for id, driver := range next.drivers {
		if previous.drivers[id] == nil || discovered[id] != nil {
			added[id] = driver
		}
	}
	var sessions map[string]*session
	if len(added) > 0 {
		sessions = manager.initialSessions(next, added)
	}
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if manager.closed {
		return false
	}
	manager.preferred = preferred
	for id, current := range sessions {
		if prior := manager.sessions[id]; prior == nil || !prior.driver.Info().Available {
			manager.sessions[id] = current
		}
	}
	manager.registry.Store(next)
	manager.startDriversLocked(added, len(next.archives) > 0)
	manager.bus.Publish(capri.Event{"type": "sessions_changed", "params": map[string]any{"runtimesChanged": true}})
	return applied
}
