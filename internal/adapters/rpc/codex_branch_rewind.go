package rpc

import (
	"context"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// The public rewind request addresses a Host ID. Never treat that ID as a
// native thread ID, including for conversations discovered outside the Host.
func (driver *Driver) rewindPeer(req capri.RewindRequest) (*peer, error) {
	driver.mu.RLock()
	defer driver.mu.RUnlock()
	var found *peer
	for id, connection := range driver.peers {
		if connection.publicID != req.SessionID {
			continue
		}
		if found != nil || connection.id != id || !protocol.SameWorkspace(connection.cwd, req.Cwd) || connection.client != driver.client || connection.driver != driver {
			return nil, protocol.ErrConflict
		}
		found = connection
	}
	if found == nil {
		return nil, protocol.ErrNotFound
	}
	return found, nil
}

func (driver *Driver) Rewind(ctx context.Context, req capri.RewindRequest) (capri.RewindResult, error) {
	var out capri.RewindResult
	if driver.Kind != "codex" {
		return out, protocol.ErrUnsupported
	}
	if req.SessionID == "" || req.Cwd == "" || req.RuntimeID != driver.Kind ||
		req.Action != capri.RewindActionList && (req.Action != capri.RewindActionExecute || req.Mode != capri.ConversationOnly || req.EntryID == "" || !req.Confirmed) {
		return out, protocol.ErrInvalid
	}
	p, err := driver.rewindPeer(req)
	if err != nil {
		return out, err
	}
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	points, turns, err := p.codexBranchPoints(ctx, true)
	if err != nil {
		return out, err
	}
	if req.Action == capri.RewindActionList {
		out.Points = make([]capri.RewindPoint, 0, len(points))
	}
	for index, point := range points {
		// Revert drops a suffix. Invalidate even a valid target when another
		// turn has been added since the user reviewed the list.
		tip := stdio.Text(turns[len(turns)-1]["id"])
		entry := branchEntryID(p.id, tip+"\x00"+point.ID)
		if req.Action == capri.RewindActionList {
			row := capri.RewindPoint{EntryID: entry, Index: index, Summary: protocol.BranchPreview(point.Text)}
			if seconds, ok := turns[point.turn]["startedAt"].(float64); ok {
				row.Timestamp = int64(seconds * 1000)
			}
			out.Points = append(out.Points, row)
			continue
		}
		if entry != req.EntryID {
			continue
		}
		result, err := call(p.client, ctx, "thread/revert", object{"threadId": p.id, "beforeTurnId": point.ID})
		if err != nil {
			return out, err
		}
		if !p.matchesThread(stdio.Map(result["thread"]), p.id) {
			return out, protocol.ErrConflict
		}
		if err := checkCodexPrefix(ctx, p.client, p.id, turns[:point.turn]); err != nil {
			return out, err
		}
		out.Mode, out.TargetPromptIndex, out.PromptText = req.Mode, &index, point.Text
		return out, nil
	}
	if req.Action == capri.RewindActionExecute {
		return out, protocol.ErrConflict
	}
	return out, nil
}
