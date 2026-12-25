package opencode

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func entryDigest(nativeID, payload string) string {
	sum := sha256.Sum256([]byte(nativeID + "\x00" + payload))
	return hex.EncodeToString(sum[:16])
}

func (d *Driver) Branch(ctx context.Context, source protocol.HistorySource, action capri.BranchAction, entryID string) (protocol.BranchResult, error) {
	var out protocol.BranchResult
	if source.NativeID == "" {
		return out, protocol.ErrInvalid
	}
	switch action {
	case capri.BranchActionClone:
		var forked ocSessionInfo
		if err := d.postData(ctx, "/api/session/"+url.PathEscape(source.NativeID)+"/fork", object{}, &forked); err != nil {
			return out, mapAPIError(err)
		}
		if forked.ID == "" || forked.ID == source.NativeID {
			return out, protocol.ErrConflict
		}
		now := time.Now().UnixMilli()
		child := protocol.DiscoveredSession{
			HistorySource: protocol.HistorySource{
				ID:       d.ArchiveID(forked.ID),
				NativeID: forked.ID,
				Cwd:      source.Cwd,
			},
			Title:   forked.Title,
			Created: max(now, forked.Time.Created),
			Updated: max(now, forked.Time.Updated),
		}
		out.Session = &child
		return out, nil

	case capri.BranchActionList, capri.BranchActionFork:
		var (
			msgs []ocMessage
			err  error
		)
		if action == capri.BranchActionList {
			msgs, err = d.loadMessagesAsc(ctx, source.NativeID)
		} else {
			msgs, err = d.fetchMessagesAsc(ctx, true, source.NativeID)
		}
		if err != nil {
			return out, err
		}
		var list []capri.BranchMessage
		var matched *ocMessage
		for i := range msgs {
			if msgs[i].Type != "user" {
				continue
			}
			id := entryDigest(source.NativeID, "fork:"+msgs[i].ID)
			if action == capri.BranchActionList {
				idx := len(list)
				list = append(list, capri.BranchMessage{
					Index:   &idx,
					EntryID: id,
					Text:    protocol.BranchPreview(msgs[i].Text),
				})
			} else if id == entryID {
				matched = &msgs[i]
				break
			}
		}
		if action == capri.BranchActionList {
			if list == nil {
				list = []capri.BranchMessage{}
			}
			out.Data.Messages = list
			return out, nil
		}
		if matched == nil {
			return out, protocol.ErrInvalid
		}
		var forked ocSessionInfo
		if err := d.postData(ctx, "/api/session/"+url.PathEscape(source.NativeID)+"/fork", object{"before": matched.ID}, &forked); err != nil {
			return out, mapAPIError(err)
		}
		if forked.ID == "" || forked.ID == source.NativeID {
			return out, protocol.ErrConflict
		}
		text := matched.Text
		now := time.Now().UnixMilli()
		child := protocol.DiscoveredSession{
			HistorySource: protocol.HistorySource{
				ID:       d.ArchiveID(forked.ID),
				NativeID: forked.ID,
				Cwd:      source.Cwd,
			},
			Title:   forked.Title,
			Created: max(now, forked.Time.Created),
			Updated: max(now, forked.Time.Updated),
		}
		out.Data.Text = &text
		out.Session = &child
		return out, nil

	default:
		return out, protocol.ErrUnsupported
	}
}

func (d *Driver) rewindTargetPeer(req capri.RewindRequest) (*peer, error) {
	d.peersMu.RLock()
	defer d.peersMu.RUnlock()
	var found *peer
	for _, p := range d.peers {
		if p.publicID != req.SessionID {
			continue
		}
		if found != nil || p.cwd != req.Cwd {
			return nil, protocol.ErrConflict
		}
		found = p
	}
	if found == nil {
		return nil, protocol.ErrNotFound
	}
	return found, nil
}

func messageHasFileChanges(m ocMessage) bool {
	if m.Snapshot == nil {
		return false
	}
	if len(m.Snapshot.Files) > 0 {
		return true
	}
	return m.Snapshot.Start != "" && m.Snapshot.End != "" && m.Snapshot.Start != m.Snapshot.End
}

func (d *Driver) diffFiles(ctx context.Context, nativeID, fromID, toID string) ([]string, error) {
	q := url.Values{}
	if fromID != "" {
		q.Set("from", fromID)
	}
	if toID != "" && toID != fromID {
		q.Set("to", toID)
	}
	var diffs []ocFileDiff
	if err := d.getData(ctx, true, "/api/session/"+url.PathEscape(nativeID)+"/diff?"+q.Encode(), &diffs); err != nil {
		return nil, mapAPIError(err)
	}
	seen := make(map[string]bool)
	var files []string
	for _, diff := range diffs {
		name := diff.name()
		if name != "" && !seen[name] {
			seen[name] = true
			files = append(files, name)
		}
	}
	return files, nil
}

func (d *Driver) Rewind(ctx context.Context, req capri.RewindRequest) (capri.RewindResult, error) {
	var out capri.RewindResult
	if req.SessionID == "" || req.Cwd == "" || req.RuntimeID != RuntimeID {
		return out, protocol.ErrInvalid
	}
	if req.Action != capri.RewindActionList && req.Action != capri.RewindActionPreview && req.Action != capri.RewindActionExecute {
		return out, protocol.ErrInvalid
	}
	if req.Action != capri.RewindActionList {
		if req.Mode != capri.ConversationOnly && req.Mode != capri.ConversationAndFiles {
			return out, protocol.ErrUnsupported
		}
		if req.EntryID == "" || (req.Action == capri.RewindActionExecute && !req.Confirmed) {
			return out, protocol.ErrInvalid
		}
	}
	p, err := d.rewindTargetPeer(req)
	if err != nil {
		return out, err
	}
	msgs, err := d.fetchMessagesAsc(ctx, true, p.id)
	if err != nil {
		return out, err
	}
	if len(msgs) == 0 {
		out.Points = []capri.RewindPoint{}
		if req.Action == capri.RewindActionList {
			return out, nil
		}
		return out, protocol.ErrConflict
	}
	tip := msgs[len(msgs)-1].ID
	type turnPoint struct {
		msg      ocMessage
		entryID  string
		hasFiles bool
	}
	var turns []turnPoint
	var lastUserID string
	for _, m := range msgs {
		if m.Type == "user" {
			lastUserID = m.ID
			turns = append(turns, turnPoint{
				msg:     m,
				entryID: entryDigest(p.id, tip+"\x00"+m.ID),
			})
		} else if m.Type == "assistant" && len(turns) > 0 && messageHasFileChanges(m) {
			turns[len(turns)-1].hasFiles = true
		}
	}
	// Revert spans the suffix.
	for i := len(turns) - 2; i >= 0; i-- {
		turns[i].hasFiles = turns[i].hasFiles || turns[i+1].hasFiles
	}
	if req.Action == capri.RewindActionList {
		out.Points = make([]capri.RewindPoint, len(turns))
		for i, t := range turns {
			out.Points[i] = capri.RewindPoint{
				EntryID:        t.entryID,
				Index:          i,
				Timestamp:      t.msg.Time.Created,
				Summary:        protocol.BranchPreview(t.msg.Text),
				HasFileChanges: t.hasFiles,
			}
		}
		return out, nil
	}

	matchIdx := -1
	for i, t := range turns {
		if t.entryID == req.EntryID {
			matchIdx = i
			break
		}
	}
	if matchIdx < 0 {
		return out, protocol.ErrConflict
	}
	target := turns[matchIdx]

	if req.Mode == capri.ConversationAndFiles {
		files, err := d.diffFiles(ctx, p.id, target.msg.ID, lastUserID)
		if err != nil {
			return out, err
		}
		raw, _ := json.Marshal(files)
		previewID := entryDigest(p.id, target.entryID+"\x00"+req.Mode+"\x00"+string(raw))
		if req.Action == capri.RewindActionPreview {
			out.PreviewID = previewID
			out.Mode = req.Mode
			out.TargetPromptIndex = &matchIdx
			out.PromptText = target.msg.Text
			out.CleanFiles = files
			return out, nil
		}
		if req.PreviewID != previewID {
			return out, protocol.ErrConflict
		}
	} else if req.Action == capri.RewindActionPreview {
		return out, protocol.ErrInvalid
	}

	var staged ocRevert
	if err := d.postData(ctx, "/api/session/"+url.PathEscape(p.id)+"/revert/stage", object{
		"messageID": target.msg.ID,
		"files":     req.Mode == capri.ConversationAndFiles,
	}, &staged); err != nil {
		return out, mapAPIError(err)
	}
	if err := d.doJSON(ctx, true, http.MethodPost, "/api/session/"+url.PathEscape(p.id)+"/revert/commit", object{}, nil); err != nil {
		// Best-effort clear staged revert on commit failure.
		_ = d.doJSON(context.Background(), true, http.MethodDelete, "/api/session/"+url.PathEscape(p.id)+"/revert", nil, nil)
		return out, mapAPIError(err)
	}
	var reverted []string
	for _, f := range staged.Files {
		if name := strings.TrimSpace(f.name()); name != "" {
			reverted = append(reverted, name)
		}
	}
	out.Mode = req.Mode
	out.TargetPromptIndex = &matchIdx
	out.PromptText = target.msg.Text
	out.RevertedFiles = reverted
	return out, nil
}
