package rpc

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type agyTurn struct {
	prompt   strings.Builder
	replyID  string
	answered bool
}

type agyCursor struct {
	replyID string
	fork    bool
}

type agyBranches struct {
	turns       []*agyTurn
	latestReply strings.Builder
	cursors     map[string]agyCursor
}

func (b *agyBranches) update(u object) {
	if u["sessionUpdate"] == "cursor_update" {
		id := stdio.Text(u["cursorId"])
		if id == "" {
			return
		}
		cursor, known := b.cursors[id]
		if !known {
			anchor := stdio.Map(u["anchor"])
			if anchor["type"] != "agent_message" || anchor["position"] != "after" {
				return
			}
			cursor.replyID = stdio.Text(anchor["messageId"])
		}
		if caps, ok := u["capabilities"]; ok {
			cursor.fork = stdio.Map(stdio.Map(caps)["fork"]) != nil
		}
		b.cursors[id] = cursor
		return
	}
	var turn *agyTurn
	if len(b.turns) > 0 {
		turn = b.turns[len(b.turns)-1]
	}
	if u["sessionUpdate"] == "user_message_chunk" {
		if turn == nil || turn.answered {
			turn = &agyTurn{}
			b.turns = append(b.turns, turn)
			b.latestReply.Reset()
		}
		turn.prompt.WriteString(stdio.Text(stdio.Map(u["content"])["text"]))
		turn.answered = turn.prompt.String() == "/compact"
		return
	}
	if turn == nil {
		return
	}
	switch u["sessionUpdate"] {
	case "agent_message_chunk":
		turn.answered = true
		turn.replyID = stdio.Text(u["messageId"])
		b.latestReply.WriteString(stdio.Text(stdio.Map(u["content"])["text"]))
	case "agent_thought_chunk", "tool_call", "tool_call_update":
		turn.answered = true
		turn.replyID = ""
	}
}

func (b *agyBranches) points() []branchPoint {
	byReply := make(map[string]string)
	for id, c := range b.cursors {
		if c.fork && c.replyID != "" && (byReply[c.replyID] == "" || id < byReply[c.replyID]) {
			byReply[c.replyID] = id
		}
	}
	var points []branchPoint
	for _, turn := range b.turns {
		if id := byReply[turn.replyID]; id != "" {
			points = append(points, branchPoint{ID: id, Text: turn.prompt.String()})
		}
	}
	return points
}

// The Host resolves the source under its session lock. agy peers live in
// individual processes, outside the shared driver's connection pool.
func (d *Driver) branchAGY(ctx context.Context, source protocol.HistorySource, action capri.BranchAction, entryID string) (protocol.BranchResult, error) {
	var out protocol.BranchResult
	history := agyBranches{cursors: make(map[string]agyCursor)}
	client, params, err := d.loadAGY(ctx, source, history.update)
	if err != nil {
		return out, err
	}
	defer client.Close()
	if params == nil {
		return out, protocol.ErrUnsupported
	}
	if len(history.turns) == 0 {
		return out, protocol.ErrConflict
	}
	if action != capri.BranchActionClone {
		points := history.points()
		for _, point := range points {
			id := branchEntryID(source.NativeID, "cursor:"+point.ID)
			if action == capri.BranchActionList {
				out.Data.Messages = append(out.Data.Messages, capri.BranchMessage{EntryID: id, Text: protocol.BranchPreview(point.Text)})
			} else if id == entryID {
				params["cursorId"] = point.ID
			}
		}
		// agy 1.6.3 has no cursors. Bind the latest-only choice to the
		// observed tip so a later turn invalidates an open picker.
		if len(points) == 0 {
			last := history.turns[len(history.turns)-1]
			// A replay may assign fresh message IDs to the same transcript.
			tip := "latest:" + strconv.Itoa(len(history.turns)) + ":" + last.prompt.String() + "\x00" + history.latestReply.String()
			id := branchEntryID(source.NativeID, tip)
			if action == capri.BranchActionList {
				out.Data.Messages = []capri.BranchMessage{{EntryID: id, Text: "最新进度 · " + protocol.BranchPreview(last.prompt.String())}}
			} else if entryID != id {
				return out, protocol.ErrInvalid
			}
		} else if action == capri.BranchActionFork && params["cursorId"] == nil {
			return out, protocol.ErrInvalid
		}
		if action == capri.BranchActionList {
			return out, nil
		}
	}
	result, err := call(client, ctx, "session/fork", params)
	if err != nil {
		return out, agyError(err)
	}
	id := stdio.Text(result["sessionId"])
	if id == "" || id == source.NativeID {
		return out, protocol.ErrConflict
	}
	now := time.Now().UnixMilli()
	child := d.discovered(id, source.Cwd, "", "", now, now)
	child.Roots = source.Roots
	out.Session = &child
	return out, nil
}
