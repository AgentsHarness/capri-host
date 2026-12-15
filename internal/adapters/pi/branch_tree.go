package pi

import (
	"slices"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (path branchPath) branchMessages(raw []any) []capri.BranchMessage {
	messages := make([]capri.BranchMessage, 0, len(raw))
	for _, item := range raw {
		row := stdio.Map(item)
		id, text := stdio.Text(row["entryId"]), stdio.Text(row["text"])
		if path.entries[id].user && text != "" {
			messages = append(messages, capri.BranchMessage{EntryID: id, Text: protocol.BranchPreview(text)})
		}
	}
	return messages
}

// Drop nodes appended by Pi when opening the snapshot before counting branches.
// Only the frozen source's labels and short previews leave the adapter.
func (path branchPath) branchTreeRows(nodes []any) []capri.BranchNode {
	type pending struct {
		node  object
		depth int
	}
	var stack []pending
	push := func(children []any, depth int, root bool) {
		children = slices.DeleteFunc(children, func(raw any) bool {
			entry := stdio.Map(stdio.Map(raw)["entry"])
			_, found := path.entries[stdio.Text(entry["id"])]
			return !found
		})
		if !root && len(children) > 1 {
			depth++
		}
		for i := len(children) - 1; i >= 0; i-- {
			stack = append(stack, pending{stdio.Map(children[i]), depth})
		}
	}
	push(nodes, 0, true)
	rows := make([]capri.BranchNode, 0, len(path.entries))
	for len(stack) > 0 {
		next := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		entry := stdio.Map(next.node["entry"])
		id := stdio.Text(entry["id"])
		message := stdio.Map(entry["message"])
		role := stdio.Text(message["role"])
		if role == "" {
			role = stdio.Text(entry["type"])
		}
		text := branchText(message, role)
		rows = append(rows, capri.BranchNode{
			BranchMessage: capri.BranchMessage{EntryID: id, Text: protocol.BranchPreview(text)},
			Role:          role,
			Label:         new(protocol.BranchPreview(stdio.Text(next.node["label"]))),
			Depth:         next.depth,
			Leaf:          id == path.leaf,
			Forkable:      path.entries[id].user && role == "user" && (entry["type"] == nil || entry["type"] == "message") && text != "",
		})
		push(stdio.List(next.node["children"]), next.depth, false)
	}
	return rows
}

func branchText(message object, role string) string {
	if role != "user" && role != "assistant" {
		return stdio.Text(message["toolName"])
	}
	for _, raw := range stdio.List(message["content"]) {
		block := stdio.Map(raw)
		if text := stdio.Text(block["text"]); block["type"] == "text" && text != "" {
			return text
		}
	}
	return stdio.Text(message["content"])
}
