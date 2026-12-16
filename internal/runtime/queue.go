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
}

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
			item["editable"] = next.Behavior == capri.FollowUp && next.editable()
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

func (current *session) discardSteers() {
	current.queue = slices.Delete(current.queue, 0, current.steerCount())
}

func (current *session) noteDrained(n int) {
	for _, row := range current.queue[:n] {
		current.drainedSteers = append(current.drainedSteers, row.ID)
	}
}

func (current *session) dequeue(event protocol.Event) {
	if current.hosted {
		if len(event.Steered) == 0 {
			return
		}
		// A native message can still arrive after clear_queue. The delivered
		// blocks are authoritative, never borrow a subsequent row's images.
		current.flush()
		id := uniqueID("steer")
		if len(current.drainedSteers) > 0 {
			id = current.drainedSteers[0]
			current.drainedSteers = current.drainedSteers[1:]
		} else if current.steerCount() > 0 {
			// During a clear, the provider can report delivery before the
			// RPC returns. Remove exactly this FIFO head from the candidates.
			id = current.queue[0].ID
			current.markSettled(id)
			current.queue = slices.Delete(current.queue, 0, 1)
			current.queueChanged()
		}
		current.publishInput(protocol.Prompt{ID: id, Behavior: capri.Steer, Blocks: event.Steered}, time.Now().UnixMilli())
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
		current.completeTurn("end_turn", "")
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

// A steer may land after Pi's last poll. At settlement there are no more
// in-flight deliveries: reclaim only an exact, acknowledged native queue.
func (current *session) advance(generation uint64, id string, event protocol.Event) {
	current.op.Lock()
	defer current.endOp()
	current.mu.Lock()
	if current.generation != generation || !current.settling || current.active == nil || current.active.ID != id {
		current.mu.Unlock()
		return
	}
	if n := current.steerCount(); n > 0 {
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
		n = current.steerCount()
		if err != nil || removed != n {
			current.finish("error", "无法确认引导消息是否已送达，已暂停后续队列")
			current.mu.Unlock()
			if err != nil {
				current.stop()
			}
			return
		}
		if n > 0 && !current.queueCapabilities()[capri.FollowUp] {
			current.finish("error", "引导未送达，当前运行时不支持后续排队")
			current.mu.Unlock()
			return
		}
		for i := range n {
			current.queue[i].Behavior = capri.FollowUp
		}
	}
	if current.cancelSettled {
		event.Type = protocol.Cancelled
	}
	current.settling, current.cancelSettled = false, false
	reason, message := terminalResult(event)
	if event.Type != protocol.Done || len(current.queue) == 0 {
		current.finish(reason, message)
		current.mu.Unlock()
		return
	}
	current.completeTurn(reason, message)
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

// Steers occupy a read-only prefix, follow-ups never leave the host until
// dispatch. A failed promotion goes back into its original follow-up slot.
func (current *session) sendSteer(ctx context.Context, peer protocol.HostQueue, item, original queueEntry, restore int) error {
	deadline, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	queued, err := peer.Steer(deadline, item.Prompt)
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
			current.queue = slices.Insert(current.queue, current.steerCount()+restore, original)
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
	current.op.Lock()
	defer current.endOp()
	if err := ctx.Err(); err != nil {
		return err
	}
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
			n := current.steerCount()
			if generation != current.generation || err != nil || removed < 0 || removed > n {
				current.mu.Unlock()
				if err != nil {
					return err
				}
				return protocol.ErrConflict
			}
			current.noteDrained(n - removed)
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
	if item.Behavior == capri.Steer {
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
		first := current.steerCount()
		item.Behavior = capri.Steer
		copy(current.queue[first+1:index+1], current.queue[first:index])
		current.queue[first] = item
		current.queueChanged()
		current.mu.Unlock()
		return current.sendSteer(ctx, peer, item, original, index-first)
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
	locked := current.steerCount()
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
