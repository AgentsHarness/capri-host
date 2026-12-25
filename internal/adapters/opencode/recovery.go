package opencode

import (
	"cmp"
	"context"
	"encoding/json"
	"net/url"
	"strconv"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// /api/event is volatile. Hold live events for this peer only while reading the
// missing durable events and checking the native session's current state.
type streamRecovery struct {
	cancel context.CancelFunc
	done   chan struct{}
	live   []ocEvent
}

func (p *peer) handleEvent(ev ocEvent) {
	p.eventMu.Lock()
	defer p.eventMu.Unlock()
	if p.recovery != nil {
		p.recovery.live = append(p.recovery.live, ev)
		return
	}
	p.dispatchEvent(ev)
}

func (p *peer) awaitStream(ctx context.Context) error {
	if err := p.driver.waitSSEReady(ctx); err != nil {
		return err
	}
	for {
		select {
		case <-p.done:
			return protocol.ErrConflict
		default:
		}
		p.eventMu.Lock()
		gap := p.recovery
		p.eventMu.Unlock()
		if gap == nil {
			return ctx.Err()
		}
		select {
		case <-gap.done:
		case <-ctx.Done():
			return ctx.Err()
		case <-p.done:
			return protocol.ErrConflict
		}
	}
}

func (p *peer) recoverStream(parent context.Context) {
	p.eventMu.Lock()
	defer p.eventMu.Unlock()
	ctx, cancel := context.WithCancel(parent)
	gap := &streamRecovery{cancel: cancel, done: make(chan struct{})}
	if previous := p.recovery; previous != nil {
		previous.cancel()
		gap.live = previous.live
	}
	p.recovery = gap
	go p.reconcileStream(ctx, gap, p.turnID, p.posted, p.lastSeq)
}

func (p *peer) reconcileStream(ctx context.Context, gap *streamRecovery, turn string, posted <-chan struct{}, after *int64) {
	defer gap.cancel()
	defer close(gap.done)
	if posted != nil {
		select {
		case <-posted:
		case <-ctx.Done():
			p.eventMu.Lock()
			if p.recovery == gap {
				p.recovery = nil
			}
			p.eventMu.Unlock()
			return
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	// The log and the new subscription overlap. The per-session durable
	// sequence drops duplicates, including a second terminal for the same turn.
	if after != nil {
		path := "/api/experimental/session/" + url.PathEscape(p.id) + "/log?follow=false&after=" + strconv.FormatInt(*after, 10)
		logCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		_ = p.driver.readEvents(logCtx, path, nil, func(ev ocEvent) {
			p.eventMu.Lock()
			defer p.eventMu.Unlock()
			if p.recovery == gap && ev.Durable != nil {
				p.dispatchEvent(ev)
			}
		})
		cancel()
	}
	p.eventMu.Lock()
	stillActive := p.turnID == turn && turn != "" && p.recovery == gap
	p.eventMu.Unlock()
	var terminal *protocol.Event
	if stillActive {
		terminal = p.recoveredExecution(ctx)
	}
	version := p.inboxVersion()
	var items []ocInboxItem
	err := p.driver.getData(ctx, false, "/api/session/"+url.PathEscape(p.id)+"/inbox", &items)
	var delivered []string
	if err == nil && stillActive {
		delivered = p.confirmDelivered(ctx, items)
	}
	interactions := p.loadInteractions(ctx)

	p.eventMu.Lock()
	defer p.eventMu.Unlock()
	if p.recovery != gap {
		return
	}
	p.recovery = nil
	select {
	case <-p.done:
		return
	default:
	}
	if err == nil {
		p.emitInbox(p.replaceInbox(version, items))
	}
	p.applyInteractions(interactions)
	for _, id := range delivered {
		p.applyInboxEvent("session.inbox.delivered", 0, inboxEvent{InboxID: id})
	}
	for _, ev := range gap.live {
		p.dispatchEvent(ev)
	}
	if terminal != nil && p.turnID == turn {
		p.endExecution(*terminal)
	}
}

// The active map is authoritative for running sessions. Older servers can
// instead expose the latest busy/idle timestamps or explicit session status.
func (p *peer) recoveredExecution(ctx context.Context) *protocol.Event {
	var active map[string]json.RawMessage
	known := p.driver.getData(ctx, false, "/api/session/active", &active) == nil && active != nil
	if _, running := active[p.id]; running {
		return nil
	}
	var sess ocSessionInfo
	err := p.driver.getData(ctx, false, "/api/session/"+url.PathEscape(p.id), &sess)
	if err != nil || sess.ID != p.id {
		return disconnectedEvent()
	}
	if sess.Status == "busy" || sess.Status == "running" || !known && sess.Time.Busy > sess.Time.Idle {
		return nil
	}
	switch sess.Outcome {
	case "failed":
		return &protocol.Event{Type: protocol.Failed, Text: "OpenCode 执行失败"}
	case "interrupted":
		return &protocol.Event{Type: protocol.Cancelled}
	case "succeeded":
		return &protocol.Event{Type: protocol.Done}
	}
	if sess.Status == "idle" || sess.Time.Idle > 0 && sess.Time.Idle >= sess.Time.Busy {
		return &protocol.Event{Type: protocol.Done}
	}
	return disconnectedEvent()
}

func disconnectedEvent() *protocol.Event {
	return &protocol.Event{Type: protocol.Failed, Text: "OpenCode 事件流中断，无法确认回合结果"}
}

func (p *peer) finishExecution(ev ocEvent) {
	var data struct {
		Error  ocStructuredError
		Reason string
	}
	_ = json.Unmarshal(ev.Data, &data)
	result := protocol.Event{Type: protocol.Done}
	switch ev.Type {
	case "session.execution.failed":
		result = protocol.Event{Type: protocol.Failed, Text: cmp.Or(data.Error.Message, "OpenCode 执行失败")}
	case "session.execution.interrupted":
		result.Type = protocol.Cancelled
		if data.Reason != "user" && data.Reason != "" {
			result = protocol.Event{Type: protocol.Failed, Text: "会话已中断 (" + data.Reason + ")"}
		}
	}
	p.endExecution(result)
}

func (p *peer) endExecution(result protocol.Event) {
	if p.turnID == "" {
		return
	}
	result.TurnID, p.turnID = p.turnID, ""
	clear(p.dialogs)
	p.mu.Lock()
	clear(p.ownPromptIDs)
	p.mu.Unlock()
	p.clearRetry()
	p.emit(result)
}
