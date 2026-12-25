package opencode

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type steerEntry struct {
	inboxID  string
	promptID string
	blocks   []capri.ContentBlock
}

func (p *peer) snapshotInboxLocked() []protocol.InboxItem {
	out := make([]protocol.InboxItem, 0, len(p.inbox))
	for _, item := range p.inbox {
		promptID := ""
		for _, entry := range p.steers {
			if entry.inboxID == item.ID {
				promptID = entry.promptID
				break
			}
		}
		out = append(out, item.toProtocol(promptID))
	}
	return out
}

func (p *peer) emitInbox(items []protocol.InboxItem) {
	if items == nil {
		items = []protocol.InboxItem{}
	}
	p.emit(protocol.Event{Type: protocol.InboxUpdated, InboxItems: items})
}

func (p *peer) Steer(ctx context.Context, prompt protocol.Prompt) (bool, error) {
	err := p.sendPrompt(ctx, prompt, true)
	return err == nil, err
}

func (p *peer) sendPrompt(ctx context.Context, prompt protocol.Prompt, steer bool) error {
	text, files := promptParts(prompt.Blocks)
	body := object{"text": text}
	if id := opencodeMessageID(prompt.ID); id != "" {
		body["id"] = id
	}
	if steer {
		body["delivery"] = "steer"
	}
	if len(files) > 0 {
		body["files"] = files
	}
	return p.submitPrompt(ctx, prompt, "prompt", body)
}

// A prompt can be delivered, cancelled or demoted before POST returns its inbox
// ID. Defer only the affected events, leaving the shared SSE reader free.
func (p *peer) submitPrompt(ctx context.Context, prompt protocol.Prompt, endpoint string, body object) error {
	if err := p.awaitStream(ctx); err != nil {
		return err
	}
	steer := body["delivery"] == "steer"
	p.eventMu.Lock()
	if p.posted != nil {
		p.eventMu.Unlock()
		return protocol.ErrBusy
	}
	p.posted = make(chan struct{})
	if !steer {
		p.turnID = prompt.ID
	}
	p.eventMu.Unlock()

	var item ocInboxItem
	path := "/api/session/" + url.PathEscape(p.id) + "/" + endpoint
	var err error
	if endpoint == "command" {
		err = p.driver.doJSON(ctx, true, http.MethodPost, path, body, nil)
	} else {
		err = p.driver.postData(ctx, path, body, &item)
		if err == nil && steer && item.ID == "" {
			err = protocol.ErrConflict
		}
	}

	p.eventMu.Lock()
	defer p.eventMu.Unlock()
	close(p.posted)
	p.posted = nil
	if err == nil && endpoint == "prompt" {
		if item.ID == "" {
			item.ID, _ = body["id"].(string)
		}
		p.mu.Lock()
		if steer {
			p.steers = append(p.steers, steerEntry{inboxID: item.ID, promptID: prompt.ID, blocks: slices.Clone(prompt.Blocks)})
		} else if item.ID != "" {
			p.ownPromptIDs[item.ID] = true
		}
		p.mu.Unlock()
	} else if err != nil && !steer {
		p.turnID = ""
	}
	for _, ev := range p.early {
		p.applyEvent(ev)
	}
	p.early = nil
	return mapAPIError(err)
}

func (p *peer) dispatchEvent(ev ocEvent) {
	if ev.Durable != nil {
		if p.lastSeq != nil && *p.lastSeq >= ev.Durable.Seq {
			return
		}
		p.lastSeq = &ev.Durable.Seq
	}
	if p.posted != nil && (strings.HasPrefix(ev.Type, "session.inbox.") || strings.HasPrefix(ev.Type, "session.execution.")) {
		p.early = append(p.early, ev)
		return
	}
	p.applyEvent(ev)
}

func (p *peer) steerIndexLocked(id string) int {
	return slices.IndexFunc(p.steers, func(e steerEntry) bool { return e.inboxID == id })
}

type inboxEvent struct {
	InboxID  string      `json:"inboxID"`
	Delivery string      `json:"delivery"`
	Item     ocInboxItem `json:"item"`
}

func (p *peer) handleInboxEvent(ev ocEvent) {
	var data inboxEvent
	if json.Unmarshal(ev.Data, &data) != nil || data.InboxID == "" {
		return
	}
	p.applyInboxEvent(ev.Type, ev.Created, data)
}

func (p *peer) applyInboxEvent(kind string, created int64, data inboxEvent) {
	id := data.InboxID
	if kind == "session.inbox.cancelled" && p.deleting == id {
		p.deleteCancelled = true
		return
	}
	p.mu.Lock()
	p.inboxRevision++
	index := slices.IndexFunc(p.inbox, func(it ocInboxItem) bool { return it.ID == id })
	var popped ocInboxItem
	release := false
	switch kind {
	case "session.inbox.enqueued":
		data.Item.ID, data.Item.SessionID, data.Item.Time.Created = id, p.id, created
		if index >= 0 {
			p.inbox[index] = data.Item
		} else {
			p.inbox = append(p.inbox, data.Item)
		}
	case "session.inbox.delivery.changed":
		if index >= 0 {
			p.inbox[index].Delivery = data.Delivery
		}
		release = data.Delivery == "queue"
	case "session.inbox.cancelled", "session.inbox.delivered":
		release = true
		if index >= 0 {
			popped = p.inbox[index]
			p.inbox = slices.Delete(p.inbox, index, index+1)
		}
	}
	own := p.ownPromptIDs[id]
	var entry steerEntry
	if release {
		delete(p.ownPromptIDs, id)
		if i := p.steerIndexLocked(id); i >= 0 {
			entry = p.steers[i]
			p.steers = slices.Delete(p.steers, i, i+1)
		}
	}
	snapshot := p.snapshotInboxLocked()
	p.mu.Unlock()
	p.emitInbox(snapshot)
	if kind != "session.inbox.delivered" {
		if entry.promptID != "" {
			p.emit(protocol.Event{Type: protocol.SteerCancelled, TurnID: entry.promptID})
		}
		return
	}
	if entry.promptID != "" {
		prompt := &protocol.Prompt{ID: entry.promptID, Behavior: capri.Steer, Blocks: entry.blocks}
		p.emit(protocol.Event{Type: protocol.SteerDrained, Drained: 1, Submission: prompt})
		p.emit(protocol.Event{Type: protocol.Dequeue, Steered: entry.blocks, Submission: prompt})
	} else if !own && popped.Type == "user" {
		_, _, blocks := popped.extractUser()
		if len(blocks) > 0 {
			if p.turnID == "" {
				p.turnID = id
			}
			p.emit(protocol.Event{Type: protocol.NativeInput, Submission: &protocol.Prompt{ID: id, Behavior: capri.Steer, Blocks: blocks}})
		}
	}
}

// If the log is unavailable, absence from the inbox alone cannot distinguish
// cancellation from delivery. Only a native user message proves delivery.
func (p *peer) confirmDelivered(ctx context.Context, items []ocInboxItem) []string {
	p.mu.Lock()
	tracked := slices.Clone(p.steers)
	p.mu.Unlock()
	var delivered []string
	for _, entry := range tracked {
		if slices.ContainsFunc(items, func(it ocInboxItem) bool { return it.ID == entry.inboxID }) {
			continue
		}
		var msg ocMessage
		path := "/api/session/" + url.PathEscape(p.id) + "/message/" + url.PathEscape(entry.inboxID)
		if err := p.driver.getData(ctx, false, path, &msg); err == nil && msg.ID == entry.inboxID && msg.Type == "user" {
			delivered = append(delivered, entry.inboxID)
		}
	}
	return delivered
}

func (p *peer) inboxVersion() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.inboxRevision
}

// A list response started before an enqueue or delivery must not undo that event.
func (p *peer) replaceInbox(version uint64, items []ocInboxItem) []protocol.InboxItem {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.inboxRevision == version {
		p.inboxRevision++
		p.inbox = items
	}
	return p.snapshotInboxLocked()
}

func (p *peer) seedInbox() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	version := p.inboxVersion()
	var items []ocInboxItem
	if err := p.driver.getData(ctx, false, "/api/session/"+url.PathEscape(p.id)+"/inbox", &items); err != nil {
		return
	}
	p.eventMu.Lock()
	defer p.eventMu.Unlock()
	if snapshot := p.replaceInbox(version, items); len(snapshot) > 0 {
		p.emitInbox(snapshot)
	}
}

func (p *peer) ClearQueue(ctx context.Context) (int, error) {
	p.mu.Lock()
	tracked := slices.Clone(p.steers)
	p.mu.Unlock()
	if len(tracked) == 0 {
		return 0, nil
	}
	path := "/api/session/" + url.PathEscape(p.id) + "/inbox"
	var items []ocInboxItem
	if err := p.driver.getData(ctx, true, path, &items); err != nil {
		return 0, mapAPIError(err)
	}
	present := make(map[string]string, len(items))
	for _, it := range items {
		present[it.ID] = it.Delivery
	}
	var removed []string
	var failures []error
	for _, entry := range tracked {
		delivery, ok := present[entry.inboxID]
		if !ok {
			// A delivery may be in flight. Only its native event can settle it.
			continue
		}
		if delivery == "queue" {
			p.eventMu.Lock()
			p.applyInboxEvent("session.inbox.delivery.changed", 0, inboxEvent{InboxID: entry.inboxID, Delivery: delivery})
			p.eventMu.Unlock()
			continue
		}
		deleted, err := p.deleteSteer(ctx, path, entry.inboxID)
		if err != nil {
			failures = append(failures, err)
		} else if deleted {
			removed = append(removed, entry.promptID)
		}
	}
	// A count is enough for a successful clear. On partial failure the Host
	// must retire exactly the acknowledged IDs, retaining all retryable rows.
	if len(failures) > 0 {
		for _, id := range removed {
			p.emit(protocol.Event{Type: protocol.SteerCancelled, TurnID: id})
		}
	}
	return len(removed), errors.Join(failures...)
}

func (p *peer) removeDeletedSteer(id string) bool {
	p.mu.Lock()
	index := p.steerIndexLocked(id)
	if index < 0 {
		p.mu.Unlock()
		return false
	}
	p.steers = slices.Delete(p.steers, index, index+1)
	p.inboxRevision++
	p.inbox = slices.DeleteFunc(p.inbox, func(it ocInboxItem) bool { return it.ID == id })
	snapshot := p.snapshotInboxLocked()
	p.mu.Unlock()
	p.emitInbox(snapshot)
	return true
}

func (p *peer) deleteSteer(ctx context.Context, path, id string) (bool, error) {
	p.eventMu.Lock()
	p.mu.Lock()
	tracked := p.steerIndexLocked(id) >= 0
	p.mu.Unlock()
	if !tracked {
		p.eventMu.Unlock()
		return false, nil
	}
	p.deleting = id
	p.eventMu.Unlock()
	err := p.driver.doJSON(ctx, true, http.MethodDelete, path+"/"+url.PathEscape(id), nil, nil)
	p.eventMu.Lock()
	defer p.eventMu.Unlock()
	cancelled := p.deleteCancelled
	p.deleting, p.deleteCancelled = "", false
	// A cancellation event is an acknowledgement if the HTTP response was lost.
	if err == nil || cancelled {
		return p.removeDeletedSteer(id), nil
	}
	if errors.Is(mapAPIError(err), protocol.ErrNotFound) {
		return false, nil
	}
	return false, mapAPIError(err)
}
