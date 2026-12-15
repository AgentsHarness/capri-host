package runtime

import (
	"context"
	"maps"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// A plain Peer may consume its own busy inputs through Start and Dequeue.
// Only hosted follow-ups can be mutated here. Native queue notification
// capabilities belong exclusively to the backend that owns the session.
func setQueueCapabilities(driver protocol.Driver, available bool, caps map[string]bool) {
	_, store := driver.(protocol.SessionStore)
	_, controls := driver.(protocol.QueueController)
	native := store && controls
	caps[capri.FollowUp] = available && caps[capri.FollowUp]
	caps[capri.Steer] = available && caps[capri.Steer]
	caps[capri.HostQueue] = !store && (caps[capri.FollowUp] || caps[capri.Steer]) && caps[capri.HostQueue]
	for _, key := range []string{capri.QueueEdit, capri.QueueRemove, capri.QueueReorder, capri.QueueInterject} {
		caps[key] = (native || caps[capri.HostQueue]) && caps[capri.FollowUp] && caps[key]
	}
	caps[capri.QueueClear] = available && (native || caps[capri.HostQueue]) && caps[capri.QueueClear]
	_, interject := driver.(protocol.Interjector)
	caps[capri.Interject] = available && interject && caps[capri.Interject]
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
	if _, declared := caps[capri.HostQueue]; !declared && hosted {
		legacyQueueDefaults(caps)
	}
	setQueueCapabilities(driver, info.Available, caps)
	return caps
}

func (current *session) queueCapabilities() map[string]bool {
	caps := queueCapabilities(current.driver, current.hosted)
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
	owner, err := manager.resolve(id)
	if err != nil {
		return err
	}
	if id != "" {
		state := owner.state()
		if state == nil || runtimeID != "" && runtimeID != state.RuntimeID || cwd != "" && cwd != state.Cwd {
			return missing
		}
	}
	return owner.queueAccess(key)
}

func (owner sessionOwner) queueAccess(key string) error {
	var caps map[string]bool
	if current := owner.current; current != nil {
		current.mu.Lock()
		defer current.mu.Unlock()
		if current.closed {
			return missing
		}
		caps = current.queueCapabilities()
	} else {
		caps = queueCapabilities(owner.driver, false)
	}
	if key == "status" && (caps[capri.FollowUp] || caps[capri.Steer] || caps[capri.Interject]) || caps[key] {
		return nil
	}
	return protocol.ErrUnsupported
}

func (manager *Manager) Interject(ctx context.Context, req capri.QueueRequest, text string) (any, error) {
	if text == "" {
		return nil, protocol.ErrInvalid
	}
	if req.SessionID == "" && !manager.RequireSession() {
		req.SessionID = manager.legacy.Snapshot().SessionID
	}
	owner, err := manager.resolve(req.SessionID)
	if err != nil {
		return nil, err
	}
	state := owner.state()
	if state == nil || req.RuntimeID != "" && req.RuntimeID != state.RuntimeID || req.Cwd != "" && req.Cwd != state.Cwd {
		return nil, missing
	}
	if err := owner.queueAccess(capri.Interject); err != nil {
		return nil, err
	}
	return owner.driver.(protocol.Interjector).Interject(ctx, req, text)
}
