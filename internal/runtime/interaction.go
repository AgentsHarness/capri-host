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
	req.Questions = slices.Clone(req.Questions)
	for i := range req.Questions {
		req.Questions[i].Options = slices.Clone(req.Questions[i].Options)
	}
	if !response.Valid(req) || current.cancelSettled || current.settling || !clientResponseEnabled(current.driver.Info()) {
		current.replying++
		current.mu.Unlock()
		current.deliver(generation, reply, protocol.Answer{Cancelled: true})
		return
	}
	id := uniqueID("dialog")
	switch req.Kind {
	case protocol.Question, protocol.Questions, protocol.Input, protocol.MCPElicit:
		limit := 30 * time.Minute
		if current.active != nil && current.active.QuestionTimeout != nil {
			limit = *current.active.QuestionTimeout
		}
		// A provider can withdraw its own dialog sooner (e.g. Pi's explicit timeout).
		if req.Timeout <= 0 || (limit > 0 && limit < req.Timeout) {
			req.Timeout = limit
		}
	default:
		if req.Timeout <= 0 {
			req.Timeout = 15 * time.Minute
		}
	}
	req.Timeout = min(req.Timeout, 24*time.Hour)
	wire := response.Pending(current.record.ID, id, req, time.Now())
	var timer *time.Timer
	if wire.DeadlineAt > 0 {
		timer = time.AfterFunc(time.Until(time.UnixMilli(wire.DeadlineAt)), func() {
			current.RespondInteraction(capri.ClientResponse{RequestID: id, SessionID: wire.SessionID,
				ReceivedAt: wire.ReceivedAt, InteractionKind: wire.InteractionKind, Error: "timeout"})
		})
	}
	current.pending[id] = dialog{wire: wire, request: req, reply: reply, timer: timer}
	current.progressLocked()
	current.publish(wire.Event())
	current.mu.Unlock()
}

func (current *session) withdrawInteraction(generation uint64, nativeID string) {
	current.mu.Lock()
	defer current.mu.Unlock()
	if generation != current.generation || nativeID == "" {
		return
	}
	for id, item := range current.pending {
		if item.request.NativeID == nativeID {
			current.resolve(id, true, false)
			current.touchIdleLocked()
			return
		}
	}
}

func (current *session) resolve(id string, cancelled, timedOut bool) {
	item := current.pending[id]
	if item.timer != nil {
		item.timer.Stop()
	}
	delete(current.pending, id)
	current.progressLocked()
	current.publish(capri.Event{"type": "client_request_resolved", "requestId": id,
		"receivedAt": item.wire.ReceivedAt, "interactionKind": item.wire.InteractionKind, "cancelled": cancelled, "timedOut": timedOut})
}

func (current *session) clearPending() {
	for id := range current.pending {
		current.resolve(id, true, false)
	}
}

// A claim removes the card before I/O. Even a failed native write may have
// reached the peer, so never restore it or retry it on a new connection.
func (current *session) RespondInteraction(body capri.ClientResponse) error {
	current.mu.Lock()
	if current.peer != nil {
		select {
		case <-current.peer.Done():
			current.detachLocked("Agent 进程已退出")
		default:
		}
	}
	item, found := current.pending[body.RequestID]
	if !found || body.SessionID != item.wire.SessionID || body.ReceivedAt != item.wire.ReceivedAt {
		current.mu.Unlock()
		return protocol.ErrNotFound
	}
	if body.InteractionKind != item.wire.InteractionKind {
		current.mu.Unlock()
		return protocol.ErrInvalid
	}
	timedOut := item.wire.DeadlineAt > 0 && time.Now().UnixMilli() >= item.wire.DeadlineAt
	expired := timedOut || current.cancelSettled || current.settling
	answer := protocol.Answer{Cancelled: true}
	if !expired {
		var err error
		answer, err = response.Decode(item.request, body)
		if err != nil {
			current.mu.Unlock()
			return err
		}
	}
	current.resolve(body.RequestID, answer.Cancelled, timedOut)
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
		current.progressLocked()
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
	return info.Available && info.Capabilities[capri.ClientResponseCap]
}

// Host-managed sessions always have a scoped responder. An independent
// session store must be able to check and claim the original card itself.
func supportsClientResponse(driver protocol.Driver, info capri.RuntimeInfo) bool {
	_, store := driver.(protocol.SessionStore)
	_, scoped := driver.(protocol.InteractionResponder)
	return clientResponseEnabled(info) && (!store || scoped)
}

func (manager *Manager) RespondInteraction(body capri.ClientResponse) error {
	if !body.ValidEnvelope() {
		return protocol.ErrInvalid
	}
	owner, err := manager.resolve(body.SessionID)
	if err != nil {
		return err
	}
	responder, ok := owner.records.(protocol.InteractionResponder)
	if !ok || !clientResponseEnabled(owner.driver.Info()) {
		return protocol.ErrUnsupported
	}
	return responder.RespondInteraction(body)
}
