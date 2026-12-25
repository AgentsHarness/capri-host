package opencode

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (d *Driver) ArchiveID(nativeID string) string {
	hash := sha256.Sum256([]byte(nativeID))
	return RuntimeID + "_" + hex.EncodeToString(hash[:16])
}

func (d *Driver) ArchiveChanges() <-chan string {
	d.archiveMu.Lock()
	defer d.archiveMu.Unlock()
	if d.archiveCh == nil {
		d.archiveCh = make(chan string, 64)
	}
	return d.archiveCh
}

func (d *Driver) notifyArchive(nativeID string) {
	if nativeID == "" || d.archiveClosed.Load() {
		return
	}
	d.archiveMu.Lock()
	ch := d.archiveCh
	d.archiveMu.Unlock()
	if ch == nil {
		return
	}
	select {
	case ch <- nativeID:
	default:
	}
}

func (d *Driver) CloseArchive() {
	if d.archiveClosed.Swap(true) {
		return
	}
	d.stopSSE()
	d.archiveMu.Lock()
	if d.archiveCh != nil {
		close(d.archiveCh)
		d.archiveCh = nil
	}
	d.archiveMu.Unlock()
}

func (d *Driver) discoveredSession(s ocSessionInfo) (protocol.DiscoveredSession, bool) {
	if s.ID == "" || s.ParentID != "" || !filepath.IsAbs(s.Location.Directory) {
		return protocol.DiscoveredSession{}, false
	}
	return protocol.DiscoveredSession{
		HistorySource: protocol.HistorySource{
			ID:       d.ArchiveID(s.ID),
			NativeID: s.ID,
			Cwd:      filepath.Clean(s.Location.Directory),
		},
		Title:   cmp.Or(strings.TrimSpace(s.Title), "New session"),
		Created: s.Time.Created,
		Updated: cmp.Or(s.Time.Updated, s.Time.Created),
	}, true
}

func (d *Driver) listAllSessions(ctx context.Context, autoStart, archived bool) ([]protocol.DiscoveredSession, error) {
	var out []protocol.DiscoveredSession
	cursor := ""
	seen := make(map[string]bool)
	for range 50 {
		q := url.Values{}
		q.Set("limit", "100")
		q.Set("archived", strconv.FormatBool(archived))
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		var page ocSessionsResponse
		if err := d.doJSON(ctx, autoStart, http.MethodGet, "/api/session?"+q.Encode(), nil, &page); err != nil {
			return nil, err
		}
		for _, s := range page.Data {
			if row, ok := d.discoveredSession(s); ok && !seen[row.NativeID] {
				seen[row.NativeID] = true
				out = append(out, row)
			}
		}
		if len(page.Data) == 0 || page.Cursor.Next == nil || *page.Cursor.Next == "" || *page.Cursor.Next == cursor {
			break
		}
		cursor = *page.Cursor.Next
	}
	return out, nil
}

func (d *Driver) ArchiveSessions(ctx context.Context) ([]protocol.DiscoveredSession, error) {
	if _, err := d.endpoint(ctx, false); err == nil {
		return d.listAllSessions(ctx, false, false)
	}
	return d.listSessionsSQLite(ctx, false)
}

func (d *Driver) ArchiveSession(ctx context.Context, nativeID string) (protocol.DiscoveredSession, error) {
	var sess ocSessionInfo
	err := d.getData(ctx, false, "/api/session/"+url.PathEscape(nativeID), &sess)
	if err != nil && (errors.Is(err, errServerNotRunning) || d.BaseURL == "") {
		if errors.Is(err, errServerNotRunning) {
			sess, err = d.sessionByIDSQLite(ctx, nativeID)
		} else if sqlSess, sqlErr := d.sessionByIDSQLite(ctx, nativeID); sqlErr == nil {
			sess, err = sqlSess, nil
		}
	}
	if err != nil {
		return protocol.DiscoveredSession{}, mapAPIError(err)
	}
	if sess.Time.Archived > 0 || sess.ParentID != "" {
		return protocol.DiscoveredSession{}, protocol.ErrNotFound
	}
	row, ok := d.discoveredSession(sess)
	if !ok {
		return protocol.DiscoveredSession{}, protocol.ErrNotFound
	}
	return row, nil
}

func (d *Driver) fetchMessagesAsc(ctx context.Context, autoStart bool, nativeID string) ([]ocMessage, error) {
	var all []ocMessage
	cursor := ""
	for range 100 {
		q := url.Values{}
		q.Set("limit", "200")
		if cursor != "" {
			q.Set("cursor", cursor)
		} else {
			q.Set("order", "asc")
		}
		var page struct {
			Data   []ocMessage `json:"data"`
			Cursor ocCursor    `json:"cursor"`
		}
		if err := d.doJSON(ctx, autoStart, http.MethodGet, "/api/session/"+url.PathEscape(nativeID)+"/message?"+q.Encode(), nil, &page); err != nil {
			return nil, mapAPIError(err)
		}
		all = append(all, page.Data...)
		if len(page.Data) == 0 || page.Cursor.Next == nil || *page.Cursor.Next == "" || *page.Cursor.Next == cursor {
			break
		}
		cursor = *page.Cursor.Next
	}
	return all, nil
}

func (d *Driver) loadMessagesAsc(ctx context.Context, nativeID string) ([]ocMessage, error) {
	if _, err := d.endpoint(ctx, false); err == nil {
		return d.fetchMessagesAsc(ctx, false, nativeID)
	}
	return d.fetchMessagesSQLite(ctx, nativeID)
}

func (d *Driver) Replay(ctx context.Context, source protocol.HistorySource) ([]map[string]any, error) {
	if source.NativeID == "" {
		return nil, protocol.ErrInvalid
	}
	var (
		sess ocSessionInfo
		msgs []ocMessage
		err  error
	)
	if _, epErr := d.endpoint(ctx, false); epErr == nil {
		err = d.getData(ctx, false, "/api/session/"+url.PathEscape(source.NativeID), &sess)
		if err != nil {
			return nil, mapAPIError(err)
		}
		if source.Cwd != "" && sess.Location.Directory != "" && !protocol.SameWorkspace(sess.Location.Directory, source.Cwd) {
			return nil, protocol.ErrConflict
		}
		msgs, err = d.fetchMessagesAsc(ctx, false, source.NativeID)
		if err != nil {
			return nil, err
		}
		return buildReplayRows(source.ID, msgs), nil
	}
	sess, err = d.sessionByIDSQLite(ctx, source.NativeID)
	if err != nil {
		return nil, err
	}
	if source.Cwd != "" && sess.Location.Directory != "" && !protocol.SameWorkspace(sess.Location.Directory, source.Cwd) {
		return nil, protocol.ErrConflict
	}
	msgs, err = d.fetchMessagesSQLite(ctx, source.NativeID)
	if err != nil {
		return nil, err
	}
	return buildReplayRows(source.ID, msgs), nil
}

func buildReplayRows(publicID string, msgs []ocMessage) []map[string]any {
	var rows []map[string]any
	promptID := ""
	turnStart := int64(0)
	inTurn := false

	emit := func(stamp int64, span protocol.ThoughtSpan, update object) {
		meta := object{}
		if promptID != "" {
			meta["promptId"] = promptID
		}
		if stamp > 0 {
			meta["agentTimestampMs"] = float64(stamp)
		}
		if turnStart > 0 {
			meta["turnStartMs"] = float64(turnStart)
			meta["streamStartMs"] = float64(turnStart)
		}
		span.Attach(meta)
		row := object{
			"timestamp": float64(stamp),
			"method":    "session/update",
			"params": object{
				"sessionId": publicID,
				"update":    update,
				"_meta":     meta,
			},
		}
		rows = append(rows, row)
	}

	finishTurn := func(stamp int64, stopReason string) {
		if !inTurn {
			return
		}
		update := object{
			"sessionUpdate": "turn_completed",
			"prompt_id":     promptID,
			"stop_reason":   stopReason,
		}
		if turnStart > 0 && stamp >= turnStart {
			update["elapsed_ms"] = float64(stamp - turnStart)
		}
		emit(stamp, protocol.ThoughtSpan{}, update)
		inTurn = false
	}

	for _, m := range msgs {
		switch m.Type {
		case "user":
			if inTurn {
				finishTurn(m.Time.Created, "end_turn")
			}
			promptID = m.ID
			turnStart = m.Time.Created
			inTurn = true
			if m.Text != "" {
				emit(m.Time.Created, protocol.ThoughtSpan{}, object{
					"sessionUpdate": "user_message_chunk",
					"content":       object{"type": "text", "text": m.Text},
				})
			}
			for _, f := range m.Files {
				if f.Data != "" && strings.HasPrefix(f.Mime, "image/") {
					emit(m.Time.Created, protocol.ThoughtSpan{}, object{
						"sessionUpdate": "user_message_chunk",
						"content":       object{"type": "image", "data": f.Data, "mimeType": f.Mime},
					})
				}
			}

		case "shell":
			shellPrompt := m.ID
			shellStart := m.Time.Created
			shellEnd := cmp.Or(m.Time.Completed, shellStart)
			prevPrompt, prevStart, prevInTurn := promptID, turnStart, inTurn
			if !inTurn {
				promptID = shellPrompt
				turnStart = shellStart
				inTurn = true
				emit(shellStart, protocol.ThoughtSpan{}, object{
					"sessionUpdate": "user_message_chunk",
					"content": object{
						"type":  "text",
						"text":  m.Command,
						"_meta": object{"bash_command": m.Command},
					},
				})
			}
			toolID := "shell-" + cmp.Or(m.ShellID, m.ID)
			emit(shellStart, protocol.ThoughtSpan{}, buildTool(toolID, "shell", "in_progress", object{"command": m.Command}, nil, nil, "").Update(protocol.ToolCall))
			status := "completed"
			if m.Status != "exited" && m.Status != "" {
				status = "failed"
			}
			meta := object{}
			if code, ok := exitCodeFloat(m.Exit); ok {
				meta["exitCode"] = code
				if code != 0 {
					status = "failed"
				}
			}
			if shellEnd >= shellStart {
				meta["durationMs"] = shellEnd - shellStart
			}
			var content []ocToolContent
			if m.Output != nil && m.Output.Output != "" {
				content = []ocToolContent{{Type: "text", Text: m.Output.Output}}
			}
			emit(shellEnd, protocol.ThoughtSpan{}, buildTool(toolID, "shell", status, object{"command": m.Command}, content, meta, "").Update(protocol.ToolUpdate))
			if !prevInTurn {
				stop := "end_turn"
				if m.Status == "killed" {
					stop = "cancelled"
				}
				finishTurn(shellEnd, stop)
				promptID, turnStart, inTurn = prevPrompt, prevStart, false
			}

		case "assistant":
			if !inTurn {
				promptID = m.ID
				turnStart = m.Time.Created
				inTurn = true
			}
			for i, raw := range m.Content {
				var part ocAssistantPart
				if json.Unmarshal(raw, &part) != nil {
					continue
				}
				switch part.Type {
				case "reasoning":
					if part.Text == "" {
						continue
					}
					span := protocol.ThoughtSpan{
						ID:      fmt.Sprintf("%s:r:%d", m.ID, i),
						StartMs: part.Time.Created,
						EndMs:   part.Time.Completed,
					}
					emit(cmp.Or(part.Time.Created, m.Time.Created), span, object{
						"sessionUpdate": "agent_thought_chunk",
						"content":       object{"type": "text", "text": part.Text},
					})
				case "text":
					if part.Text == "" {
						continue
					}
					emit(cmp.Or(part.Time.Completed, m.Time.Completed, m.Time.Created), protocol.ThoughtSpan{}, object{
						"sessionUpdate": "agent_message_chunk",
						"content":       object{"type": "text", "text": part.Text},
					})
				case "tool":
					var st ocToolState
					_ = json.Unmarshal(part.State, &st)
					callStamp := cmp.Or(part.Time.Ran, part.Time.Created, m.Time.Created)
					emit(callStamp, protocol.ThoughtSpan{}, buildTool(part.ID, part.Name, "in_progress", st.Input, nil, nil, "").Update(protocol.ToolCall))
					if st.Status == "completed" || st.Status == "error" {
						status := "completed"
						errText := ""
						if st.Status == "error" {
							status = "failed"
							if st.Error != nil {
								errText = cmp.Or(st.Error.Message, "tool failed")
							}
						}
						meta := st.Metadata
						endStamp := cmp.Or(part.Time.Completed, m.Time.Completed, callStamp)
						if endStamp >= callStamp && callStamp > 0 {
							if meta == nil {
								meta = object{}
							}
							if _, has := meta["durationMs"]; !has {
								meta["durationMs"] = endStamp - callStamp
							}
						}
						emit(endStamp, protocol.ThoughtSpan{}, buildTool(part.ID, part.Name, status, st.Input, st.Content, meta, errText).Update(protocol.ToolUpdate))
					}
				}
			}
			if m.Tokens != nil && !m.Tokens.zero() {
				streamEnd := cmp.Or(m.Time.Streamed, m.Time.Completed, m.Time.Created)
				apiDur := int64(0)
				if m.Time.Created > 0 && streamEnd > m.Time.Created {
					apiDur = streamEnd - m.Time.Created
				}
				genDur := int64(0)
				if m.Time.FirstToken > 0 && (m.Time.Created == 0 || m.Time.FirstToken >= m.Time.Created) && streamEnd > m.Time.FirstToken {
					genDur = streamEnd - m.Time.FirstToken
				}
				ttft := int64(0)
				if m.Time.Created > 0 && m.Time.FirstToken >= m.Time.Created {
					ttft = m.Time.FirstToken - m.Time.Created
				}
				delta := m.Tokens.toDelta(m.Cost, apiDur)
				delta.GenDurationMs = genDur
				delta.FirstTokenMs = ttft
				modelID := ""
				if m.Model != nil {
					modelID = m.Model.fullID()
				}
				emit(streamEnd, protocol.ThoughtSpan{}, object{
					"sessionUpdate": "usage_update",
					"modelId":       modelID,
					"usage":         delta,
				})
			}

		case "compaction":
			reason := cmp.Or(m.Reason, "auto")
			stamp := cmp.Or(m.Time.Completed, m.Time.Created)
			switch m.Status {
			case "completed":
				emit(stamp, protocol.ThoughtSpan{}, object{
					"sessionUpdate": "auto_compact_completed",
					"reason":        reason,
				})
			case "failed":
				emit(stamp, protocol.ThoughtSpan{}, object{
					"sessionUpdate": "auto_compact_failed",
					"reason":        reason,
				})
			}
			if (m.Tokens != nil && !m.Tokens.zero()) || (m.Cost != nil && *m.Cost > 0) {
				var tok ocTokens
				if m.Tokens != nil {
					tok = *m.Tokens
				}
				delta := tok.toDelta(m.Cost, 0)
				modelID := ""
				if m.Model != nil {
					modelID = m.Model.fullID()
				}
				emit(stamp, protocol.ThoughtSpan{}, object{
					"sessionUpdate": "usage_update",
					"modelId":       modelID,
					"usage":         delta,
				})
			}

		case "idle":
			stop := "end_turn"
			switch m.Outcome {
			case "interrupted":
				stop = "cancelled"
			case "failed":
				stop = "error"
			}
			finishTurn(m.Time.Created, stop)
		}
	}
	return rows
}

func (d *Driver) SearchHistory(ctx context.Context, query string, limit int, _ func([]protocol.HistoryMatch)) ([]protocol.HistoryMatch, error) {
	if strings.TrimSpace(query) == "" || limit < 1 || limit > 100 {
		return nil, protocol.ErrInvalid
	}
	if _, err := d.endpoint(ctx, false); err != nil {
		return d.searchSessionsSQLite(ctx, query, limit)
	}
	q := url.Values{}
	q.Set("search", query)
	q.Set("archived", "false")
	q.Set("limit", strconv.Itoa(limit))
	var page ocSessionsResponse
	if err := d.doJSON(ctx, false, http.MethodGet, "/api/session?"+q.Encode(), nil, &page); err != nil {
		return nil, mapAPIError(err)
	}
	hits := make([]protocol.HistoryMatch, 0, len(page.Data))
	for _, s := range page.Data {
		if row, ok := d.discoveredSession(s); ok {
			hits = append(hits, protocol.HistoryMatch{DiscoveredSession: row})
		}
	}
	return hits, nil
}

func (d *Driver) ArchivedSessions(ctx context.Context) ([]protocol.DiscoveredSession, error) {
	if _, err := d.endpoint(ctx, false); err == nil {
		return d.listAllSessions(ctx, false, true)
	}
	return d.listSessionsSQLite(ctx, true)
}

func (d *Driver) ChangeArchive(ctx context.Context, source protocol.HistorySource, action string) error {
	if source.NativeID == "" || !filepath.IsAbs(source.Cwd) {
		return protocol.ErrInvalid
	}
	switch action {
	case capri.ArchiveSession:
		return mapAPIError(d.doJSON(ctx, true, http.MethodPatch, "/api/session/"+url.PathEscape(source.NativeID), object{"archived": true}, nil))
	case capri.RestoreSession:
		return mapAPIError(d.doJSON(ctx, true, http.MethodPatch, "/api/session/"+url.PathEscape(source.NativeID), object{"archived": false}, nil))
	case capri.DeleteArchivedSession:
		return d.DeleteNative(ctx, source)
	default:
		return protocol.ErrInvalid
	}
}

func (d *Driver) DeleteNative(ctx context.Context, source protocol.HistorySource) error {
	if source.NativeID == "" || !filepath.IsAbs(source.Cwd) {
		return protocol.ErrInvalid
	}
	var sess ocSessionInfo
	if err := d.getData(ctx, true, "/api/session/"+url.PathEscape(source.NativeID), &sess); err != nil {
		return mapAPIError(err)
	}
	if sess.Location.Directory != "" && !protocol.SameWorkspace(sess.Location.Directory, source.Cwd) {
		return protocol.ErrConflict
	}
	return mapAPIError(d.doJSON(ctx, true, http.MethodDelete, "/api/session/"+url.PathEscape(source.NativeID), nil, nil))
}

func (d *Driver) Rename(ctx context.Context, raw protocol.Peer, title string) (string, error) {
	p, ok := raw.(*peer)
	if !ok {
		return "", protocol.ErrInvalid
	}
	clean := strings.TrimSpace(title)
	if clean == "" {
		return "", protocol.ErrInvalid
	}
	var updated ocSessionInfo
	if err := d.doJSON(ctx, true, http.MethodPatch, "/api/session/"+url.PathEscape(p.id), object{"title": clean}, &updated); err != nil {
		return "", mapAPIError(err)
	}
	return cmp.Or(strings.TrimSpace(updated.Title), clean), nil
}
