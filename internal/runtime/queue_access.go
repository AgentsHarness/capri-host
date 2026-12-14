package runtime

import (
	"maps"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// A plain Peer may consume its own busy inputs through Start and Dequeue.
// Only hosted follow-ups can be mutated here. Native queue notification
// capabilities belong exclusively to the backend that owns the session.
func setQueueCapabilities(available, native bool, caps map[string]bool) {
	caps[capri.FollowUp] = available && caps[capri.FollowUp]
	caps[capri.Steer] = available && caps[capri.Steer]
	caps[capri.HostQueue] = !native && (caps[capri.FollowUp] || caps[capri.Steer]) && caps[capri.HostQueue]
	for _, key := range []string{capri.QueueEdit, capri.QueueRemove, capri.QueueReorder, capri.QueueInterject} {
		caps[key] = (native || caps[capri.HostQueue]) && caps[capri.FollowUp] && caps[key]
	}
	caps[capri.QueueClear] = available && (native || caps[capri.HostQueue]) && caps[capri.QueueClear]
	caps[capri.Interject] = available && native && caps[capri.Interject]
	caps[capri.QueueEditLock] = native && caps[capri.QueueEdit] && caps[capri.QueueEditLock]
	caps[capri.NativeFollowUpPreference] = native && caps[capri.FollowUp] && caps[capri.NativeFollowUpPreference]
}

func legacyQueueDefaults(caps map[string]bool) {
	for _, key := range []string{capri.HostQueue, capri.QueueEdit, capri.QueueRemove, capri.QueueReorder, capri.QueueClear, capri.QueueInterject} {
		if _, declared := caps[key]; !declared {
			caps[key] = true
		}
	}
}

func queueCapabilities(driver protocol.Driver, hosted bool) map[string]bool {
	caps := make(map[string]bool)
	if driver == nil {
		return caps
	}
	info := driver.Info()
	maps.Copy(caps, info.Capabilities)
	_, native := driver.(NativeBackend)
	if _, declared := caps[capri.HostQueue]; !declared && hosted {
		legacyQueueDefaults(caps)
	}
	setQueueCapabilities(info.Available, native, caps)
	return caps
}

func (current *session) queueCapabilities() map[string]bool {
	caps := queueCapabilities(current.manager.drivers[current.record.Runtime], current.hosted)
	if current.hosted && current.peer != nil {
		if _, ok := current.peer.(protocol.HostQueue); !ok {
			caps[capri.Steer] = false
		}
	}
	return caps
}

// QueueAccess is also used by the HTTP admission path. Recheck managed
// operations under op + mu before committing any mutation.
func (manager *Manager) QueueAccess(id, runtimeID, cwd, key string) error {
	current, managed := manager.lookup(id)
	var caps map[string]bool
	if managed {
		if current == nil {
			return missing
		}
		current.mu.Lock()
		defer current.mu.Unlock()
		if current.closed || runtimeID != "" && runtimeID != current.record.Runtime || cwd != "" && cwd != current.record.Cwd {
			return missing
		}
		caps = current.queueCapabilities()
	} else {
		if id != "" {
			state := manager.SessionStateOf(id)
			if state == nil || runtimeID != "" && runtimeID != state.RuntimeID || cwd != "" && cwd != state.Cwd {
				return missing
			}
		}
		caps = queueCapabilities(manager.native, false)
	}
	if key == "status" && (caps[capri.FollowUp] || caps[capri.Steer] || caps[capri.Interject]) || caps[key] {
		return nil
	}
	return protocol.ErrUnsupported
}
