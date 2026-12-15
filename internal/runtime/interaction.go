package runtime

import (
	"fmt"
	"slices"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/response"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type dialog struct {
	wire    capri.PendingReq
	request protocol.Interaction
	reply   func(protocol.Answer) error
	timer   *time.Timer
}

func (current *session) request(generation uint64, req protocol.Interaction, reply func(protocol.Answer) error) {
	current.mu.Lock()
	if generation != current.generation || current.closed || reply == nil {
		current.mu.Unlock()
		return
	}
	if req.NativeID != "" {
		if current.dialogIDs == nil {
			current.dialogIDs = map[string]bool{}
		}
		if current.dialogIDs[req.NativeID] {
			current.mu.Unlock()
			return
		}
		current.dialogIDs[req.NativeID] = true
	}
	req.Options = slices.Clone(req.Options)
	if !response.Valid(req) || current.cancelSettled || current.settling || !clientResponseEnabled(current.driver.Info()) {
		current.replying++
		current.mu.Unlock()
		current.deliver(generation, reply, protocol.Answer{Cancelled: true})
		return
	}
	id := uniqueID("dialog")
	if req.Timeout <= 0 {
		req.Timeout = 15 * time.Minute
	}
	req.Timeout = min(req.Timeout, 24*time.Hour)
	wire := response.Pending(current.record.ID, id, req, time.Now())
	timer := time.AfterFunc(time.Until(time.UnixMilli(wire.DeadlineAt)), func() {
		current.respond(capri.ClientResponse{RequestID: id, Error: "timeout"})
	})
	current.pending[id] = dialog{wire: wire, request: req, reply: reply, timer: timer}
	current.publish(wire.Event())
	current.mu.Unlock()
}

func (current *session) resolve(id string, cancelled bool) {
	item := current.pending[id]
	item.timer.Stop()
	delete(current.pending, id)
	current.publish(capri.Event{"type": "client_request_resolved", "requestId": id, "method": item.wire.Method,
		"receivedAt": item.wire.ReceivedAt, "interactionKind": item.wire.InteractionKind, "cancelled": cancelled})
}

func (current *session) clearPending() {
	for id := range current.pending {
		current.resolve(id, true)
	}
}

// A claim removes the card before I/O. Even a failed native write may have
// reached the peer, so never restore it or retry it on a new connection.
func (current *session) respond(body capri.ClientResponse) error {
	current.mu.Lock()
	if current.peer != nil {
		select {
		case <-current.peer.Done():
			current.detachLocked("Agent 进程已退出")
		default:
		}
	}
	item, found := current.pending[body.RequestID]
	if !found || body.SessionID != "" && body.SessionID != item.wire.SessionID || body.ReceivedAt != 0 && body.ReceivedAt != item.wire.ReceivedAt {
		current.mu.Unlock()
		return protocol.ErrNotFound
	}
	if body.InteractionKind != "" && body.InteractionKind != item.wire.InteractionKind {
		current.mu.Unlock()
		return protocol.ErrInvalid
	}
	expired := time.Now().UnixMilli() >= item.wire.DeadlineAt
	answer := protocol.Answer{Cancelled: true}
	if !expired && !current.cancelSettled && !current.settling {
		var err error
		answer, err = response.Decode(item.request, body)
		if err != nil {
			current.mu.Unlock()
			return err
		}
	} else {
		expired = true
	}
	current.resolve(body.RequestID, answer.Cancelled)
	generation := current.generation
	current.replying++
	current.mu.Unlock()
	err := current.deliver(generation, item.reply, answer)
	if expired && err == nil {
		return protocol.ErrNotFound
	}
	return err
}

func (current *session) deliver(generation uint64, reply func(protocol.Answer) error, answer protocol.Answer) error {
	err := reply(answer)
	current.mu.Lock()
	defer current.mu.Unlock()
	if current.generation == generation {
		current.replying--
		current.touchIdleLocked()
		if err != nil {
			current.publish(capri.Event{"type": "status", "text": "交互应答写入失败，请核对当前回合", "notice": true})
			if current.peer != nil {
				peer := current.detachLocked("交互应答写入失败")
				go peer.Close()
			}
		}
	}
	if err != nil {
		return fmt.Errorf("交互应答写入失败: %v", err)
	}
	return nil
}

func clientResponseEnabled(info capri.RuntimeInfo) bool {
	enabled, declared := info.Capabilities[capri.ClientResponseCap]
	return info.Available && (!declared || enabled)
}

// Host-managed sessions always have a scoped responder. An independent
// session store must be able to check and claim the original card itself.
func supportsClientResponse(driver protocol.Driver, info capri.RuntimeInfo) bool {
	_, store := driver.(protocol.SessionStore)
	_, scoped := driver.(protocol.InteractionResponder)
	return clientResponseEnabled(info) && (!store || scoped)
}

func (manager *Manager) RespondClientRequest(id string, result map[string]any, message string) error {
	return manager.RespondInteraction(capri.ClientResponse{RequestID: id, Result: result, Error: message})
}

// Resolve a legacy ID once across all owners. Never downgrade a scoped
// answer to an ID-only write, including after a failed native claim.
func (manager *Manager) RespondInteraction(body capri.ClientResponse) error {
	if !body.ValidEnvelope() {
		return protocol.ErrInvalid
	}
	legacyID := body.SessionID == "" && body.ReceivedAt == 0
	if body.SessionID == "" {
		match, err := response.LegacyCard(manager.Snapshot().PendingRequests, body.RequestID, body.SessionID, body.ReceivedAt)
		if err != nil {
			return err
		}
		body.SessionID, body.ReceivedAt = match.SessionID, match.ReceivedAt
	}
	owner, err := manager.resolve(body.SessionID)
	if err != nil {
		return err
	}
	if !clientResponseEnabled(owner.driver.Info()) {
		return protocol.ErrUnsupported
	}
	if owner.current != nil {
		return owner.current.respond(body)
	}
	if scoped, ok := owner.driver.(protocol.InteractionResponder); ok {
		return scoped.RespondInteraction(body)
	}
	if legacy, ok := owner.driver.(interface {
		RespondClientRequest(string, map[string]any, string) error
	}); legacyID && ok {
		return legacy.RespondClientRequest(body.RequestID, body.Result, body.Error)
	}
	return protocol.ErrUnsupported
}
