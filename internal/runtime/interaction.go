package runtime

import (
	"errors"
	"strings"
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
	defer current.mu.Unlock()
	if generation != current.generation || current.closed || reply == nil {
		return
	}
	id := uniqueID("dialog")
	if req.Timeout <= 0 {
		req.Timeout = 15 * time.Minute
	}
	req.Timeout = min(req.Timeout, 24*time.Hour)
	wire := response.Pending(current.record.ID, id, req, time.Now())
	timer := time.AfterFunc(req.Timeout, func() { current.respond(id, nil, true) })
	current.pending[id] = dialog{wire: wire, request: req, reply: reply, timer: timer}
	current.publish(capri.Event{"type": "client_request", "requestId": id, "method": wire.Method, "params": wire.Params, "receivedAt": wire.ReceivedAt})
}

func (current *session) resolve(id string, cancelled bool) {
	item := current.pending[id]
	item.timer.Stop()
	delete(current.pending, id)
	current.publish(capri.Event{"type": "client_request_resolved", "requestId": id, "method": item.wire.Method, "cancelled": cancelled})
}

func (current *session) clearPending() {
	for id := range current.pending {
		current.resolve(id, true)
	}
}

// Claim under the session lock, then write to the original connection outside
// the lock. A second tab, expiry and process exit compete for the same claim.
func (current *session) respond(id string, result map[string]any, cancelled bool) (bool, error) {
	current.mu.Lock()
	item, found := current.pending[id]
	if !found {
		current.mu.Unlock()
		return false, nil
	}
	answer, err := response.Decode(item.request, result, cancelled)
	if err != nil {
		current.mu.Unlock()
		return true, err
	}
	current.resolve(id, answer.Cancelled)
	generation := current.generation
	current.replying++
	current.mu.Unlock()
	err = item.reply(answer)
	current.mu.Lock()
	if current.generation == generation {
		current.replying--
		current.touchIdleLocked()
	}
	current.mu.Unlock()
	return true, err
}

func (manager *Manager) RespondClientRequest(id string, result map[string]any, message string) error {
	if manager.native != nil && !strings.HasPrefix(id, "dialog_") {
		return manager.native.RespondClientRequest(id, result, message)
	}
	for _, current := range manager.all() {
		if found, err := current.respond(id, result, message != ""); found {
			return err
		}
	}
	return errors.New("请求已处理或过期")
}
