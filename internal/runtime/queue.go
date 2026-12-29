package runtime

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type queueEntry struct {
	protocol.Prompt
	version int64
	batched bool
}

func (item queueEntry) native() bool { return item.Behavior == capri.Steer || item.batched }

// Bound reconciliation history to this in-memory queue. A missing ID alone
// does not distinguish a lost enqueue from a completed or removed prompt.
func (current *session) markSettled(id string) {
	current.settledIDs = append(current.settledIDs, id)
	if len(current.settledIDs) > 64 {
		current.settledIDs = current.settledIDs[1:]
	}
}

func (current *session) queueState() map[string]any {
	entries := make([]any, 0, len(current.queue))
	hosted := current.hosted
	for _, next := range current.queue {
		item := map[string]any{"id": next.ID, "text": promptText(next.Prompt), "kind": "prompt"}
		if hosted {
			images := 0
			for _, block := range next.Blocks {
				if block["type"] == "image" {
					images++
				}
			}
			item["behavior"], item["version"], item["imageCount"] = next.Behavior, next.version, images
			item["editable"] = !next.native() && next.editable()
			if next.batched {
				item["submitted"] = true
			}
		}
		entries = append(entries, item)
	}
	state := map[string]any{"sessionId": current.record.ID, "entries": entries, "queueRevision": current.queueRevision}
	if len(current.settledIDs) > 0 {
		state["settledPromptIds"] = slices.Clone(current.settledIDs)
	}
	if hosted && current.peer != nil {
		state["steer"] = current.queueCapabilities()[capri.Steer]
	}
	if hosted {
		state["hostQueue"] = true
	}
	if current.active != nil {
		state["runningPromptId"] = current.active.ID
		state["runningText"] = promptText(*current.active)
		state["runningKind"] = "prompt"
	}
	return state
}

func (current *session) steerCount() int {
	for i, item := range current.queue {
		if item.Behavior != capri.Steer {
			return i
		}
	}
	return len(current.queue)
}

// Submitted steers precede submitted follow-ups. Remaining rows still
// belong to the Host and can be edited or reordered.
func (current *session) submittedCount() int {
	for i, item := range current.queue {
		if !item.native() {
			return i
		}
	}
	return len(current.queue)
}

func (current *session) noteDrained(rows []queueEntry) {
	for _, row := range rows {
		current.drainedInputs = append(current.drainedInputs, protocol.Prompt{ID: row.ID, Behavior: row.Behavior})
	}
}

func (current *session) drain(event protocol.Event) {
	if event.Type == protocol.SteerDrained && event.Submission != nil {
		current.settleSteer(event.Submission.ID)
		return
	}
	if !current.hosted || current.settling || current.clearing || event.Drained <= 0 {
		return
	}
	start, end := 0, current.steerCount()
	if event.Type == protocol.FollowUpDrained {
		start, end = end, current.submittedCount()
	}
	end = min(start+event.Drained, end)
	if start >= end {
		return
	}
	current.noteDrained(current.queue[start:end])
	for _, row := range current.queue[start:end] {
		if !row.batched {
			current.markSettled(row.ID)
		}
	}
	current.queue = slices.Delete(current.queue, start, end)
	current.queueChanged()
}

// An explicit prompt ID is authoritative even during a concurrent native clear.
func (current *session) settleSteer(id string) {
	if !current.hosted || id == "" {
		return
	}
	index := slices.IndexFunc(current.queue, func(row queueEntry) bool {
		return row.ID == id && row.Behavior == capri.Steer
	})
	if index < 0 {
		return
	}
	current.markSettled(id)
	current.queue = slices.Delete(current.queue, index, index+1)
	current.queueChanged()
}

func (current *session) dequeue(event protocol.Event) {
	if current.hosted {
		if len(event.Steered) == 0 {
			return
		}
		// A native message can still arrive after clear_queue. The delivered
		// blocks are authoritative, never borrow a subsequent row's images.
		current.flush()
		next := protocol.Prompt{ID: uniqueID("steer"), Behavior: capri.Steer}
		if event.Submission != nil {
			next = *event.Submission
		} else if len(current.drainedInputs) > 0 {
			next = current.drainedInputs[0]
			current.drainedInputs = current.drainedInputs[1:]
		} else if current.submittedCount() > 0 {
			// During a clear, the provider can report delivery before the
			// RPC returns. Remove exactly this FIFO head from the candidates.
			next = current.queue[0].Prompt
			if next.Behavior == capri.Steer {
				current.markSettled(next.ID)
			}
			current.queue = slices.Delete(current.queue, 0, 1)
			current.queueChanged()
		}
		next.Blocks = event.Steered
		if next.Behavior == capri.FollowUp {
			if !event.BatchMember {
				pending := current.drainedInputs
				current.completeTurn(protocol.Event{Type: protocol.Done})
				current.drainedInputs = pending
				next.Behavior = ""
				current.begin(next)
				return
			}
			current.markSettled(next.ID)
			current.queueChanged()
			next.Behavior = capri.Steer
		}
		current.publishInput(next, time.Now().UnixMilli())
		return
	}
	if len(current.queue) == 0 {
		return
	}
	next := current.queue[0].Prompt
	current.queue = slices.Delete(current.queue, 0, 1)
	if next.Behavior == capri.Steer {
		current.markSettled(next.ID)
		current.flush()
		current.queueChanged()
		current.publishInput(next, time.Now().UnixMilli())
	} else {
		current.completeTurn(protocol.Event{Type: protocol.Done})
		current.begin(next)
	}
}

func terminalResult(event protocol.Event) (string, string) {
	switch event.Type {
	case protocol.Cancelled:
		return "cancelled", ""
	case protocol.Failed:
		return "error", event.Text
	default:
		return "end_turn", ""
	}
}

// A submission may land after Pi's last poll. At settlement there are no more
// in-flight deliveries: reclaim only an exact, acknowledged native queue.
func (current *session) advance(generation uint64, id string, event protocol.Event) {
	current.op.Lock()
	defer current.endOp()
	current.mu.Lock()
	if current.generation != generation || !current.settling || current.active == nil || current.active.ID != id {
		current.mu.Unlock()
		return
	}
	if n := current.submittedCount(); current.hosted && n > 0 {
		queue := current.peer.(protocol.HostQueue)
		current.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		removed, err := queue.ClearQueue(ctx)
		cancel()
		current.mu.Lock()
		if generation != current.generation {
			current.mu.Unlock()
			return
		}
		n = current.submittedCount()
		if err != nil || removed != n {
			current.finish(protocol.Event{Type: protocol.Failed, Text: "无法确认排队消息是否已送达，已暂停后续队列"})
			current.mu.Unlock()
			if err != nil {
				current.stop()
			}
			return
		}
		if n > 0 && !current.queueCapabilities()[capri.FollowUp] {
			current.finish(protocol.Event{Type: protocol.Failed, Text: "引导未送达，当前运行时不支持后续排队"})
			current.mu.Unlock()
			return
		}
		for i := range n {
			current.queue[i].Behavior = capri.FollowUp
			current.queue[i].batched = false
		}
	}
	if current.cancelSettled {
		event.Type = protocol.Cancelled
	}
	current.settling, current.cancelSettled = false, false
	if event.Type == protocol.Cancelled && current.stall.recovery != nil && !current.closed {
		current.continueInterrupted()
		return
	}
	if event.Type != protocol.Done || len(current.queue) == 0 {
		current.finish(event)
		current.mu.Unlock()
		return
	}
	// The next prompt is already queued, so there is nothing to predict.
	current.completeTurn(protocol.Event{Type: protocol.Done})
	current.startQueued(0)
}

// Called with op and mu held. Release mu before the RPC can emit events.
func (current *session) startQueued(index int) error {
	peer := current.peer
	prompt := current.queue[index].Prompt
	current.queue = slices.Delete(current.queue, index, index+1)
	prompt.Behavior = ""
	current.begin(prompt)
	current.mu.Unlock()
	return current.submit(context.Background(), peer, prompt)
}

// A failed promotion goes back into its original follow-up slot.
func (current *session) sendQueued(ctx context.Context, peer protocol.HostQueue, item, original queueEntry, restore int) error {
	deadline, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	deliver := peer.Steer
	if item.batched {
		deliver = peer.(protocol.BatchQueue).FollowUp
	}
	queued, err := deliver(deadline, item.Prompt)
	if err == nil && queued {
		return nil
	}
	if err != nil && !errors.Is(err, protocol.ErrBusy) && !errors.Is(err, protocol.ErrInvalid) && !errors.Is(err, protocol.ErrUnsupported) && !errors.Is(err, protocol.ErrConflict) {
		// Acceptance is unknown. Replaying it as a follow-up could double-send.
		current.stop()
		return err
	}
	current.mu.Lock()
	defer current.mu.Unlock()
	for i, row := range current.queue {
		if row.ID != item.ID {
			continue
		}
		current.queue = slices.Delete(current.queue, i, i+1)
		if err != nil && restore >= 0 {
			current.queue = slices.Insert(current.queue, current.submittedCount()+restore, original)
		} else if err != nil {
			delete(current.seen, item.ID)
		} else {
			current.markSettled(item.ID)
		}
		current.queueChanged()
		break
	}
	return err
}

func (manager *Manager) ControlQueue(ctx context.Context, id string, command protocol.QueueCommand) error {
	owner, err := manager.resolve(id)
	if err != nil {
		return err
	}
	queue, ok := owner.records.(protocol.QueueController)
	if !ok {
		return unsupported
	}
	if err := owner.queueAccess(command.Capability()); err != nil {
		return err
	}
	return queue.ControlQueue(ctx, id, command)
}

func (current *session) ControlQueue(ctx context.Context, _ string, command protocol.QueueCommand) error {
	if err := current.op.LockContext(ctx); err != nil {
		return err
	}
	defer current.endOp()
	if command.Action == "interject" {
		if err := current.lockReplay(ctx); err != nil {
			return err
		}
	} else {
		current.mu.Lock()
	}
	if current.closed {
		current.mu.Unlock()
		return missing
	}
	if !current.hosted || !current.queueCapabilities()[command.Capability()] {
		current.mu.Unlock()
		return unsupported
	}
	if current.peer == nil && command.Action == "interject" {
		current.mu.Unlock()
		if err := current.open(ctx); err != nil {
			return err
		}
		current.mu.Lock()
	}
	peer, _ := current.peer.(protocol.HostQueue)
	if command.Action == "clear" {
		if peer != nil {
			// clear_queue can itself emit queue_update before its reply.
			// Only the RPC count identifies the cleared suffix. Earlier rows
			// may already be on their way to message_start.
			generation := current.generation
			current.clearing = true
			current.mu.Unlock()
			deadline, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			removed, err := peer.ClearQueue(deadline)
			cancel()
			current.mu.Lock()
			current.clearing = false
			n := current.submittedCount()
			if generation != current.generation || err != nil || removed < 0 || removed > n {
				current.mu.Unlock()
				if err != nil {
					return err
				}
				return protocol.ErrConflict
			}
			current.noteDrained(current.queue[:n-removed])
		}
		for _, row := range current.queue {
			current.markSettled(row.ID)
		}
		current.queue = nil
		current.queueChanged()
		current.mu.Unlock()
		return nil
	}
	if command.Action == "reorder" {
		defer current.mu.Unlock()
		return current.reorder(command.IDs)
	}
	if command.Action != "edit" && command.Action != "remove" && command.Action != "interject" {
		current.mu.Unlock()
		return unsupported
	}
	index := slices.IndexFunc(current.queue, func(row queueEntry) bool { return row.ID == command.ID })
	if index < 0 || (command.CheckVersion || command.ExpectedVersion != 0) && current.queue[index].version != command.ExpectedVersion {
		current.mu.Unlock()
		return fmt.Errorf("%w：队列消息已变更或已出队", protocol.ErrConflict)
	}
	original := current.queue[index]
	item := original
	if item.native() {
		current.mu.Unlock()
		return unsupported
	}
	if command.Action == "edit" || command.Action == "interject" && command.NewText != "" {
		if err := item.edit(command.NewText); err != nil {
			current.mu.Unlock()
			return err
		}
	}
	switch command.Action {
	case "edit":
		current.queue[index] = item
	case "remove":
		current.markSettled(item.ID)
		current.queue = slices.Delete(current.queue, index, index+1)
	case "interject":
		if current.settling {
			current.mu.Unlock()
			return protocol.ErrConflict
		}
		if current.active == nil {
			current.queue[index] = item
			return current.startQueued(index)
		}
		if peer == nil || !current.queueCapabilities()[capri.Steer] {
			current.mu.Unlock()
			return unsupported
		}
		restore := index - current.submittedCount()
		first := current.steerCount()
		item.Behavior = capri.Steer
		copy(current.queue[first+1:index+1], current.queue[first:index])
		current.queue[first] = item
		current.queueChanged()
		current.mu.Unlock()
		return current.sendQueued(ctx, peer, item, original, restore)
	}
	current.queueChanged()
	current.mu.Unlock()
	return nil
}

func (current *session) reorder(ids []string) error {
	if len(ids) != len(current.queue) {
		return protocol.ErrConflict
	}
	byID := make(map[string]queueEntry, len(ids))
	for _, item := range current.queue {
		byID[item.ID] = item
	}
	next := make([]queueEntry, len(ids))
	locked := current.submittedCount()
	for i, id := range ids {
		item, ok := byID[id]
		if !ok || i < locked && current.queue[i].ID != id {
			return protocol.ErrConflict
		}
		delete(byID, id)
		next[i] = item
	}
	current.queue = next
	current.queueChanged()
	return nil
}

func (item queueEntry) editable() bool {
	seen := false
	for _, block := range item.Blocks {
		switch block["type"] {
		case "text":
			meta, _ := block["_meta"].(map[string]any)
			if _, shell := meta["bash_command"]; shell || seen {
				return false
			}
			seen = true
		case "image":
		default:
			return false
		}
	}
	return true
}

func (item *queueEntry) edit(text string) error {
	if strings.TrimSpace(text) == "" {
		return protocol.ErrInvalid
	}
	if !item.editable() {
		return unsupported
	}
	blocks := slices.Clone(item.Blocks)
	index := slices.IndexFunc(blocks, func(block capri.ContentBlock) bool { return block["type"] == "text" })
	if index < 0 {
		blocks = slices.Insert(blocks, 0, capri.ContentBlock{"type": "text", "text": text})
	} else {
		blocks[index] = maps.Clone(blocks[index])
		blocks[index]["text"] = text
	}
	item.Blocks = blocks
	item.version++
	return nil
}
