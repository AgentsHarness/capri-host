package runtime

import (
	"context"
	"encoding/hex"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// A resolved ID binds both the driver and its record implementation for the
// entire operation. A failed lookup or operation never retries another driver.
type sessionOwner struct {
	id      string
	driver  protocol.Driver
	records protocol.SessionRecords
	current *session
	store   protocol.SessionStore
}

func (manager *Manager) lookup(id string) (*session, bool) {
	manager.mu.RLock()
	defer manager.mu.RUnlock()
	current, found := manager.sessions[id]
	if found && manager.registry.Load().drivers[current.kind] == nil {
		return nil, false
	}
	return current, found
}

// Keep deleted Host IDs reserved. An old browser may still send a cancel or
// load after deletion, even if a different runtime is now the default.
func (manager *Manager) reserved(id string) bool {
	i := strings.LastIndexByte(id, '_')
	if i <= 0 || len(id)-i != 33 {
		return false
	}
	prefix, suffix := id[:i], id[i+1:]
	driver := manager.registry.Load().all[prefix]
	if driver == nil {
		return false
	}
	_, store := driver.(protocol.SessionStore)
	_, err := hex.DecodeString(suffix)
	return !store && err == nil
}

func (manager *Manager) resolve(id string) (sessionOwner, error) {
	return manager.owner(id, false)
}

// Offline operations can address an unloaded record. Only the opaque store
// accepts opaque IDs without an explicit matcher. Never use defaultID here.
func (manager *Manager) owner(id string, offline bool) (sessionOwner, error) {
	var owner sessionOwner
	if id == "" {
		return owner, missing
	}
	current, found := manager.lookup(id)
	if found {
		owner = sessionOwner{id: id, driver: current.driver, records: current, current: current}
	} else if manager.reserved(id) {
		return owner, missing
	}
	var unloaded bool
	registry := manager.registry.Load()
	for _, store := range registry.stores {
		live := store.HasSession(id)
		if !live && !ownsHistory(store, id) {
			continue
		}
		if owner.driver != nil {
			return sessionOwner{}, protocol.ErrConflict
		}
		owner = sessionOwner{id: id, driver: store, records: store, store: store}
		unloaded = !live
	}
	if owner.driver == nil && offline && registry.opaque != nil {
		store := registry.opaque
		owner = sessionOwner{id: id, driver: store, records: store, store: store}
	}
	if owner.driver == nil || !offline && unloaded {
		return sessionOwner{}, missing
	}
	return owner, nil
}

func (owner sessionOwner) state() *capri.SessionState {
	state := owner.records.SessionStateOf(owner.id)
	if state == nil || state.SessionID != owner.id {
		return nil
	}
	row := *state
	row.RuntimeID = owner.driver.Info().ID
	return &row
}

// A store lends its already-attached peer. The Host only locks and releases
// connections whose attachment lifetime it manages itself.
func (owner sessionOwner) acquire(ctx context.Context) (protocol.Peer, func(), error) {
	return owner.acquireWith(ctx, openIntent{})
}

func (owner sessionOwner) acquireWith(ctx context.Context, intent openIntent) (protocol.Peer, func(), error) {
	if current := owner.current; current != nil {
		if err := current.op.LockContext(ctx); err != nil {
			return nil, nil, err
		}
		if err := current.openWith(ctx, intent); err != nil {
			current.endOp()
			return nil, nil, err
		}
		current.mu.Lock()
		peer := current.peer
		current.mu.Unlock()
		if peer == nil {
			current.endOp()
			return nil, nil, protocol.ErrConflict
		}
		return peer, current.endOp, nil
	}
	peer, err := owner.borrow(ctx)
	return peer, func() {}, err
}

func (owner sessionOwner) borrow(ctx context.Context) (protocol.Peer, error) {
	peer, result, err := owner.driver.Open(ctx, protocol.OpenOptions{ID: owner.id, NativeID: owner.id}, protocol.Sink{})
	if err != nil {
		return nil, err
	}
	if peer == nil || result.NativeID != "" && result.NativeID != owner.id {
		return nil, protocol.ErrConflict
	}
	select {
	case <-peer.Done():
		return nil, protocol.ErrConflict
	default:
		return peer, nil
	}
}

func ownsHistory(store protocol.SessionStore, id string) bool {
	matcher, ok := store.(protocol.SessionIDMatcher)
	return ok && matcher.OwnsSessionID(id)
}

func (manager *Manager) storeClaims(id string) bool {
	for _, store := range manager.registry.Load().stores {
		if store.HasSession(id) || ownsHistory(store, id) {
			return true
		}
	}
	return false
}

func checkSeeds(driver protocol.Driver, servers []map[string]any, meta ...map[string]any) error {
	if policy, ok := driver.(protocol.SessionSeedPolicy); ok {
		return policy.CheckSessionSeeds(driver.Info(), servers, meta...)
	}
	return nil
}

// Hold the operation lock through the read so eviction cannot turn a menu
// request into a session resume. A nil peer means use the local catalog.
func (owner sessionOwner) inspect(ctx context.Context) (protocol.Peer, func(), error) {
	if _, local := owner.driver.(protocol.ModelPreviewer); !local {
		return owner.acquire(ctx)
	}
	if current := owner.current; current != nil {
		if err := current.op.LockContext(ctx); err != nil {
			return nil, nil, err
		}
		current.mu.Lock()
		peer, closed := current.peer, current.closed
		current.mu.Unlock()
		if closed {
			current.endOp()
			return nil, nil, protocol.ErrConflict
		}
		return peer, current.endOp, nil
	}
	if store, ok := owner.store.(protocol.SessionUnloader); ok && store.SessionUnloaded(owner.id) {
		return nil, func() {}, nil
	}
	return owner.acquire(ctx)
}

func (owner sessionOwner) restoreForWrite(ctx context.Context) error {
	if store, ok := owner.store.(protocol.WriteRestorer); ok {
		return store.RestoreForWrite(ctx, owner.id)
	}
	return nil
}
