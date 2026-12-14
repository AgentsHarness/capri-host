package server

import "strings"

func branchPreview(text string) string {
	preview := []rune(strings.TrimSpace(text))
	return string(preview[:min(len(preview), 180)])
}

// Project only labels and short previews. Pi's raw tree also contains images,
// tool bodies and model thinking, none of which the branch picker needs.
func branchTreeRows(nodes []any, leaf string, canFork bool) []any {
	type pending struct {
		node  any
		depth int
	}
	var stack []pending
	push := func(children []any, depth int) {
		for i := len(children) - 1; i >= 0; i-- {
			stack = append(stack, pending{children[i], depth})
		}
	}
	push(nodes, 0)
	rows := []any{}
	for len(stack) > 0 {
		next := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		node, _ := next.node.(map[string]any)
		entry, _ := node["entry"].(map[string]any)
		id, _ := entry["id"].(string)
		children, _ := node["children"].([]any)
		depth := next.depth
		if id != "" {
			msg, _ := entry["message"].(map[string]any)
			role, _ := msg["role"].(string)
			if role == "" {
				role, _ = entry["type"].(string)
			}
			label, _ := node["label"].(string)
			text, _ := msg["content"].(string)
			if blocks, ok := msg["content"].([]any); ok {
				for _, v := range blocks {
					b, _ := v.(map[string]any)
					if b["type"] == "text" {
						text, _ = b["text"].(string)
						if text != "" {
							break
						}
					}
				}
			}
			switch role {
			case "user", "assistant":
			default:
				text, _ = msg["toolName"].(string)
			}
			forkable := canFork && role == "user" && (entry["type"] == nil || entry["type"] == "message") && text != "" && node["forkable"] != false
			rows = append(rows, map[string]any{"entryId": id, "role": role, "text": branchPreview(text), "label": branchPreview(label), "depth": depth, "leaf": id == leaf, "forkable": forkable})
		}
		if len(children) > 1 {
			depth++
		}
		push(children, depth)
	}
	return rows
}
