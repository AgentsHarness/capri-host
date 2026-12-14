package runtime

import (
	"context"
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
		}
		entries = append(entries, item)
	}
	state := map[string]any{"sessionId": current.record.ID, "entries": entries}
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

func (current *session) dequeue(event protocol.Event) {
	if current.hosted {
		if len(event.Steered) == 0 {
			return
		}
		// A native message can still arrive after clear_queue. The delivered
		// blocks are authoritative, never borrow a subsequent row's images.
		current.flush()
		current.publishInput(protocol.Prompt{ID: uniqueID("steer"), Behavior: capri.Steer, Blocks: event.Steered}, time.Now().UnixMilli())
		return
	}
	if len(current.queue) == 0 {
		return
	}
	next := current.queue[0].Prompt
	current.queue = slices.Delete(current.queue, 0, 1)
	if next.Behavior == capri.Steer {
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
		if err != nil || removed != n || current.steerCount() != n {
			current.finish("error", "无法确认引导消息是否已送达，已暂停后续队列")
			current.mu.Unlock()
			if err != nil {
				current.stop()
			}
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
	if deadline.Err() != nil {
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
		if err != nil {
			original.Behavior = capri.FollowUp
			if restore < 0 {
				restore = len(current.queue) - current.steerCount()
				current.publish(capri.Event{"type": "log", "text": fmt.Sprintf("引导失败，已改为排队：%v", err)})
			}
			current.queue = slices.Insert(current.queue, current.steerCount()+restore, original)
		}
		current.queueChanged()
		break
	}
	return err
}

func (manager *Manager) ControlQueue(ctx context.Context, id string, command protocol.QueueCommand) error {
	current, err := manager.controlSession(id)
	if err != nil {
		return err
	}
	current.op.Lock()
	defer current.endOp()
	if err := ctx.Err(); err != nil {
		return err
	}
	current.mu.Lock()
	if current.closed {
		current.mu.Unlock()
		return missing
	}
	if !current.hosted {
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
	peer, ok := current.peer.(protocol.HostQueue)
	if !ok && (current.peer != nil || command.Action == "interject") {
		current.mu.Unlock()
		return unsupported
	}
	if command.Action == "clear" {
		if peer != nil {
			current.mu.Unlock()
			deadline, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if _, err := peer.ClearQueue(deadline); err != nil {
				return err
			}
			current.mu.Lock()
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
	if index < 0 || command.ExpectedVersion != 0 && current.queue[index].version != command.ExpectedVersion {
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

func (item *queueEntry) edit(text string) error {
	if strings.TrimSpace(text) == "" {
		return protocol.ErrInvalid
	}
	blocks := make([]capri.ContentBlock, 0, len(item.Blocks)+1)
	seen := false
	for _, block := range item.Blocks {
		switch block["type"] {
		case "text":
			meta, _ := block["_meta"].(map[string]any)
			if _, shell := meta["bash_command"]; shell || seen {
				return unsupported
			}
			seen = true
			block = maps.Clone(block)
			block["text"] = text
		case "image":
		default:
			return unsupported
		}
		blocks = append(blocks, block)
	}
	if !seen {
		blocks = slices.Insert(blocks, 0, capri.ContentBlock{"type": "text", "text": text})
	}
	item.Blocks = blocks
	item.version++
	return nil
}
