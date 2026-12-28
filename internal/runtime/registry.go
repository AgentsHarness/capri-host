package runtime

import (
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type driverRegistry struct {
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

func newRegistry(preference string, drivers []protocol.Driver) *driverRegistry {
	registry := &driverRegistry{
		taskRegistries: make(map[string]protocol.TaskRegistry),
		hostQueues:     make(map[string]bool),
		drivers:        make(map[string]protocol.Driver),
		archives:       make(map[string]protocol.SessionArchive),
		extensions:     make(map[string]extensionSet),
	}
	for _, driver := range drivers {
		info := driver.Info()
		if info.ID == "" || strings.ContainsAny(info.ID, `/\`) || registry.drivers[info.ID] != nil {
			panic("invalid or duplicate runtime ID: " + info.ID)
		}
		registry.drivers[info.ID] = driver
		registry.registerExtensions(driver)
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
	if manager.discover == nil {
		return
	}
	manager.refreshMu.Lock()
	defer manager.refreshMu.Unlock()
	previous := manager.registry.Load()
	added := make(map[string]protocol.Driver)
	for id, driver := range previous.drivers {
		if driver.Info().Available {
			continue
		}
		candidate := manager.discover(id)
		if candidate == nil {
			continue
		}
		if info := candidate.Info(); info.ID == id && info.Available {
			added[id] = candidate
		}
	}
	if len(added) == 0 {
		return
	}
	drivers := make([]protocol.Driver, 0, len(previous.drivers))
	for id, driver := range previous.drivers {
		if added[id] != nil {
			driver = added[id]
		}
		drivers = append(drivers, driver)
	}
	next := newRegistry(manager.preferred, drivers)
	sessions := manager.initialSessions(next, added)
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if manager.closed {
		return
	}
	for id, current := range sessions {
		if prior := manager.sessions[id]; prior == nil || !prior.driver.Info().Available {
			manager.sessions[id] = current
		}
	}
	manager.registry.Store(next)
	manager.startDriversLocked(added, len(previous.archives) == 0 && len(next.archives) > 0)
	manager.bus.Publish(capri.Event{"type": "sessions_changed"})
}
