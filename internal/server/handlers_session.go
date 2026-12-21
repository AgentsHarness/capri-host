package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"path/filepath"

	"github.com/AgentsHarness/capri-host/internal/gitinfo"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (s *Server) handleListSessions(w http.ResponseWriter, r *http.Request) {
	var body capri.ListSessionsOpts
	_ = readJSON(r, &body)
	sessions, nextCursor, meta, err := s.bridge.ListSessions(r.Context(), body)
	if err != nil {
		writeAgentError(w, "session/list", err)
		return
	}
	out := map[string]any{"ok": true, "sessions": sessions}
	// 响应游标与 `_meta` 原样透传（仅非空才带；absent key ≠ off）。
	if nextCursor != "" {
		out["nextCursor"] = nextCursor
	}
	if len(meta) > 0 {
		out["meta"] = meta
	}
	writeJSON(w, 200, out)
}

// handleSessionState returns the host-side live state of
// one session (dashboard active/idle/awaiting classification).
func (s *Server) handleSessionState(w http.ResponseWriter, r *http.Request) {
	var body capri.Target
	_ = readJSON(r, &body)
	if body.SessionID == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 sessionId"})
		return
	}
	st := s.bridge.SessionStateOf(body.SessionID)
	if st == nil {
		writeJSON(w, 404, map[string]any{"ok": false, "error": "会话不在线（未在本进程创建/加载）"})
		return
	}
	writeJSON(w, 200, capri.SessionStateResponse{OK: true, Session: st.Snapshot()})
}

// handleSessionLoad switches the active session to a historical one
// (session/load), so subsequent prompts continue that conversation.
func (s *Server) handleSessionLoad(w http.ResponseWriter, r *http.Request) {
	var body capri.LoadRequest
	if err := readJSON(r, &body); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if body.SessionID == "" || body.Cwd == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 sessionId 和 cwd"})
		return
	}
	sessRes, err := s.bridge.LoadSession(r.Context(), body.SessionID, body.Cwd, body.Meta)
	if err != nil {
		writeAgentError(w, "session/load", err)
		return
	}
	// Echo models / busy so the FE can update caption + spinner even if the
	// SSE ready/busy events race with historyLoading.
	out := map[string]any{"ok": true, "sessionId": body.SessionID}
	if sessRes != nil {
		if id, ok := sessRes["runtimeId"].(string); ok && id != "" {
			out["runtimeId"] = id
		}
		if m, ok := sessRes["models"]; ok && m != nil {
			out["models"] = m
		}
		if modes, ok := sessRes["modes"]; ok && modes != nil {
			out["modes"] = modes
		}
		if co, ok := sessRes["configOptions"]; ok && co != nil {
			out["configOptions"] = co
		}
		if busy, ok := sessRes["busy"].(bool); ok {
			out["busy"] = busy
			if sessRes["compacting"] == true {
				out["compacting"] = true
			}
		}
	}
	writeJSON(w, 200, out)
}

// handleSessionUpdates fetches a session's stored updates (message history)
// and returns them as raw envelopes. The frontend replays them locally
// (deterministic ordering, no SSE broadcast drops).
func (s *Server) handleSessionUpdates(w http.ResponseWriter, r *http.Request) {
	var body capri.UpdatesRequest
	if err := readJSON(r, &body); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if body.SessionID == "" || body.Cwd == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 sessionId 和 cwd"})
		return
	}
	page, err := s.bridge.SessionUpdates(r.Context(), body.SessionID, body.Cwd, body.SessionUpdatesOpts)
	if err != nil {
		writeAgentError(w, "session/updates", err)
		return
	}
	out := capri.UpdatesResponse{
		OK: true, SessionID: body.SessionID, UpdatesPage: page,
		Projected: page.Projected, Streamed: body.Stream,
	}
	if engine, err := s.goals(body.Target, "", false, false); err == nil {
		if goal, err := engine.GoalStatus(body.SessionID); err == nil {
			out.Goal = goal
		}
	}
	if page.Projected == capri.DetailMeta {
		out.Updates = nil
	} else if out.Updates == nil {
		out.Updates = []any{}
	}
	if page.Projected != "" {
		out.OmittedBytes = &page.OmittedBytes
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if err := encodeUpdates(w, out); err != nil {
		// A partially written page must not look like a successful response.
		panic(http.ErrAbortHandler)
	}
}

// Keep the normal wire encoder for the envelope and bound its scratch space
// for large turns. The updates field precedes all user-controlled objects.
func encodeUpdates(w io.Writer, out capri.UpdatesResponse) error {
	const batchSize = 32
	rows := out.Updates
	if len(rows) <= batchSize {
		return json.NewEncoder(w).Encode(out)
	}
	out.Updates = []any{}
	metadata, err := json.Marshal(out)
	if err != nil {
		return err
	}
	// Locate the empty array in the encoded struct so that field order,
	// escaping and optional fields stay identical to json.Encoder.
	const key = `"updates":`
	pos := bytes.Index(metadata, []byte(key+"[]"))
	if pos < 0 {
		out.Updates = rows
		return json.NewEncoder(w).Encode(out)
	}
	pos += len(key)
	if _, err := w.Write(metadata[:pos]); err != nil {
		return err
	}
	for start := 0; start < len(rows); start += batchSize {
		end := min(start+batchSize, len(rows))
		batch, err := json.Marshal(rows[start:end])
		if err != nil {
			return err
		}
		// Join adjacent arrays with a comma. Keep only the outer brackets.
		if start > 0 {
			batch[0] = ','
		}
		if end < len(rows) {
			batch = batch[:len(batch)-1]
		}
		if _, err := w.Write(batch); err != nil {
			return err
		}
	}
	_, err = w.Write(append(metadata[pos+2:], '\n'))
	return err
}

func (s *Server) handleGitInfo(w http.ResponseWriter, r *http.Request) {
	var body capri.Target
	if err := readJSON(r, &body); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if body.Cwd == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 cwd"})
		return
	}
	root, err := s.openWorkspace(workspaceRequest{SessionID: body.SessionID, Cwd: body.Cwd})
	if err != nil {
		writeProtocolError(w, err)
		return
	}
	defer root.Close()
	info := gitinfo.Local(root.Name())
	out := map[string]any{"ok": true, "sessionId": body.SessionID}
	for k, v := range info {
		out[k] = v
	}
	writeJSON(w, 200, out)
}

func (s *Server) handleSessionRename(w http.ResponseWriter, r *http.Request) {
	var body capri.RenameRequest
	if err := readJSON(r, &body); err != nil || body.Title == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 title"})
		return
	}
	if !requireTarget(w, body.SessionID) {
		return
	}
	res, err := s.bridge.RenameSession(r.Context(), body.SessionID, body.Title)
	if err != nil {
		writeAgentError(w, "session/rename", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": res})
}

// handleSessionInfo serves the given session's details on demand
// (TUI /session-info analog) — no client-side state reconstruction.
func (s *Server) handleSessionInfo(w http.ResponseWriter, r *http.Request) {
	var body capri.Target
	if !readBody(w, r, &body) || !requireTarget(w, body.SessionID) {
		return
	}
	info := s.bridge.SessionInfo(body.SessionID)
	if info == nil {
		writeJSON(w, 404, map[string]any{"ok": false, "error": "未知会话"})
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "session": info})
}

func (s *Server) handleSubagentCancel(w http.ResponseWriter, r *http.Request) {
	var body capri.ActivityRequest
	if err := readJSON(r, &body); err != nil || body.SubagentID == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 subagentId"})
		return
	}
	s.activityAction(w, r, body, capri.SubagentCancel)
}

func (s *Server) handleSubagentMessage(w http.ResponseWriter, r *http.Request) {
	var body capri.ActivityRequest
	if err := readJSON(r, &body); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "请求体 JSON 格式错误"})
		return
	}
	if body.AgentAddress == "" {
		body.AgentAddress = body.SubagentID
	}
	if body.AgentAddress == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 agentAddress 或 subagentId"})
		return
	}
	if len(body.Content) == 0 && body.Text != "" {
		body.Content = []any{map[string]any{"type": "text", "text": body.Text}}
	}
	if len(body.Content) == 0 {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 text 或 content"})
		return
	}
	s.activityAction(w, r, body, capri.SubagentMessage)
}

func (s *Server) handleSessionDelete(w http.ResponseWriter, r *http.Request) {
	var body capri.Target
	if err := readJSON(r, &body); err != nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	if !requireTarget(w, body.SessionID) {
		return
	}
	res, err := s.bridge.SessionDelete(r.Context(), body.SessionID)
	if err != nil {
		writeAgentError(w, "session/delete", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": res})
}

func (s *Server) handleSessionCommands(w http.ResponseWriter, r *http.Request) {
	var target capri.CommandsRequest
	if !readBody(w, r, &target) {
		return
	}
	if target.SessionID == "" {
		writeProtocolError(w, protocol.ErrInvalid)
		return
	}
	state := s.bridge.SessionStateOf(target.SessionID)
	if !matchesCwd(state, target.Cwd) || (target.RuntimeID != "" && target.RuntimeID != state.RuntimeID) {
		writeProtocolError(w, protocol.ErrNotFound)
		return
	}
	controller, ok := s.bridge.(interface {
		SessionCommands(context.Context, string) ([]protocol.Command, error)
	})
	if !ok {
		writeProtocolError(w, protocol.ErrUnsupported)
		return
	}
	commands, err := controller.SessionCommands(r.Context(), target.SessionID)
	if err != nil {
		writeAgentError(w, "session/commands", err)
		return
	}
	if current := s.bridge.SessionStateOf(target.SessionID); current == nil || current.RuntimeID != state.RuntimeID || current.Cwd != state.Cwd {
		writeProtocolError(w, protocol.ErrConflict)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": commands})
}

func matchesCwd(state *capri.SessionState, cwd string) bool {
	return state != nil && (cwd == "" || filepath.Clean(cwd) == filepath.Clean(state.Cwd))
}

func (s *Server) handleSessionSummariesWorkspaceList(w http.ResponseWriter, r *http.Request) {
	s.workspaceSummaries(w, r, nil)
}

func (s *Server) handleSessionSummariesWorkspaceListRecent(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Limit *int `json:"limit"`
	}
	if !readBody(w, r, &body) {
		return
	}
	if body.Limit == nil {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 limit"})
		return
	}
	s.workspaceSummaries(w, r, body.Limit)
}

func (s *Server) workspaceSummaries(w http.ResponseWriter, r *http.Request, limit *int) {
	catalog, ok := s.bridge.(workspaceCatalog)
	if !ok {
		writeProtocolError(w, protocol.ErrUnsupported)
		return
	}
	result, err := catalog.WorkspaceSummaries(r.Context(), limit)
	if err != nil {
		writeAgentError(w, r.URL.Path, err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": result})
}

// handleSessionResume — POST /api/session-resume {sessionId, cwd, meta?} →
// ResumeSession. sessionId/cwd are required (400); the optional meta map
// (client-supplied seeds) is forwarded as the session/resume params `_meta`
// (the session-load analog), omitted when absent.
func (s *Server) handleSessionResume(w http.ResponseWriter, r *http.Request) {
	var body capri.LoadRequest
	if !readBody(w, r, &body) {
		return
	}
	if body.SessionID == "" || body.Cwd == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "需要 sessionId 和 cwd"})
		return
	}
	res, err := s.bridge.ResumeSession(r.Context(), body.SessionID, body.Cwd, body.Meta)
	if err != nil {
		writeAgentError(w, "session/resume", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": res})
}

func (s *Server) handleSessionClose(w http.ResponseWriter, r *http.Request) {
	var body capri.Target
	if !readBody(w, r, &body) || !requireTarget(w, body.SessionID) {
		return
	}
	res, err := s.bridge.CloseSession(r.Context(), body.SessionID)
	if err != nil {
		writeAgentError(w, "session/close", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": res})
}

func (s *Server) handleWorktreeResumeSession(w http.ResponseWriter, r *http.Request) {
	var req capri.WorktreeResumeRequest
	if readJSON(r, &req) != nil || req.SourceCwd == "" || req.SessionID == "" {
		writeProtocolError(w, protocol.ErrInvalid)
		return
	}
	if !s.checkHistoryWorkspace(w, req.SessionID, req.SourceCwd) {
		return
	}
	if !s.workspaceCapabilities().Worktree {
		writeProtocolError(w, protocol.ErrUnsupported)
		return
	}
	controller, ok := s.bridge.(protocol.WorktreeResumer)
	if !ok {
		writeProtocolError(w, protocol.ErrUnsupported)
		return
	}
	result, err := controller.ResumeWorktree(context.WithoutCancel(r.Context()), req)
	if err != nil {
		writeAgentError(w, "git/worktree/resume-session", err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "result": result})
}
