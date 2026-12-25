package acp

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (b *Bridge) HasStoredActivity(id, cwd string) bool {
	if !safeSessionID(id) || id == "." || !filepath.IsAbs(cwd) {
		return false
	}
	path := sessionUpdatesFile(b.grokHome(), cwd, id)
	file, err := openActivityFile(path, path)
	if err != nil {
		return false
	}
	file.Close()
	return true
}

func registryRows(raw any, err error, key string) ([]any, bool, error) {
	if err != nil {
		var rpc *RPCError
		if errors.As(err, &rpc) && rpc.Code == -32601 {
			return nil, false, protocol.ErrUnsupported
		}
		return nil, false, err
	}
	reply, _ := raw.(map[string]any)
	data, err := nativeResult(reply)
	if err != nil {
		return nil, false, err
	}
	items, ok := data[key].([]any)
	if !ok {
		return nil, false, errors.New("missing registry array")
	}
	return items, data["truncated"] == true || data["hasMore"] == true || data["has_more"] == true, nil
}

func fieldText(row map[string]any, keys ...string) string {
	for _, key := range keys {
		if v, ok := row[key].(string); ok && v != "" {
			return v
		}
	}
	return ""
}

func activityTask(row map[string]any) capri.ActivityTask {
	t := capri.ActivityTask{TaskID: fieldText(row, "task_id", "taskId"), SessionID: fieldText(row, "owner_session_id", "ownerSessionId", "session_id", "sessionId"),
		Command: fieldText(row, "display_command", "displayCommand", "command"), Description: fieldText(row, "description")}
	exit, ok := row["exit_code"].(float64)
	if !ok {
		exit, ok = row["exitCode"].(float64)
	}
	t.Failed = exit != 0 || row["failed"] == true || row["status"] == "failed" || row["explicitly_killed"] == true || row["explicitlyKilled"] == true || fieldText(row, "signal") != ""
	t.Running = !t.Failed && !ok && row["end_time"] == nil && row["endTime"] == nil && row["running"] != false && row["completed"] != true && row["status"] != "completed"
	return t
}

func (b *Bridge) ActivityTasks(ctx context.Context, src protocol.HistorySource) (protocol.ActivityRows[capri.ActivityTask], error) {
	var out protocol.ActivityRows[capri.ActivityTask]
	if err := b.pinProcess(ctx); err != nil {
		return out, err
	}
	defer b.unpinProcess()
	b.mu.Lock()
	s := b.sessions[src.ID]
	unloaded := s != nil && s.unloaded
	b.mu.Unlock()
	if s == nil {
		return out, protocol.ErrUnsupported
	}
	// An unloaded session has no resident Grok actor and cannot own live tasks;
	// avoid booting Grok during history replay or idle activity refreshes.
	if unloaded {
		return out, nil
	}
	reply, err := b.TaskList(ctx, src.ID)
	rows, partial, err := registryRows(reply, err, "tasks")
	if err != nil {
		return out, err
	}
	out.Partial = partial
	for _, item := range rows {
		row, _ := item.(map[string]any)
		if row["is_backgrounded"] == false || row["isBackgrounded"] == false {
			continue
		}
		t := activityTask(row)
		if t.TaskID == "" || t.SessionID != "" && t.SessionID != src.ID {
			out.Partial = true
			continue
		}
		t.SessionID = src.ID
		out.Items = append(out.Items, t)
	}
	return out, nil
}

func (b *Bridge) ActivitySubagents(ctx context.Context, src protocol.HistorySource) (protocol.ActivityRows[capri.ActivitySubagent], error) {
	var out protocol.ActivityRows[capri.ActivitySubagent]
	if err := b.pinProcess(ctx); err != nil {
		return out, err
	}
	defer b.unpinProcess()
	b.mu.Lock()
	s := b.sessions[src.ID]
	if s == nil {
		b.mu.Unlock()
		return out, protocol.ErrUnsupported
	}
	if s.unloaded {
		b.mu.Unlock()
		return out, nil
	}
	missing := maps.Clone(s.messageTargets)
	b.mu.Unlock()
	reply, err := b.XaiCall(ctx, "x.ai/subagent/list_running", map[string]any{kSessionID: src.ID})
	rows, partial, err := registryRows(reply, err, "subagents")
	if err != nil {
		return out, err
	}
	out.Partial = partial
	for _, item := range rows {
		row, _ := item.(map[string]any)
		// Some old agents used snake_case. Decode only the public fields.
		fields := map[string]any{}
		for key, val := range row {
			fields[strings.ReplaceAll(key, "_", "")] = val
		}
		data, err := json.Marshal(fields)
		var a capri.ActivitySubagent
		if err != nil || json.Unmarshal(data, &a) != nil || a.SubagentID == "" || a.ParentSessionID != "" && a.ParentSessionID != src.ID || a.ChildSessionID == src.ID {
			out.Partial = true
			continue
		}
		a.ParentSessionID = src.ID
		delete(missing, a.SubagentID)
		target, ok := b.subagentTarget(src.ID, a.SubagentID)
		canMessage := ok && target.child == a.ChildSessionID
		a.CanMessage = &canMessage
		out.Items = append(out.Items, a)
	}
	// A dropped finish event must not pin the actor indefinitely. Only a
	// complete snapshot can invalidate a capability, and never a new attempt
	// that arrived while this request was in flight.
	if !out.Partial && len(missing) > 0 {
		b.mu.Lock()
		for id, old := range missing {
			if s.messageTargets[id] == old {
				delete(s.messageTargets, id)
			}
		}
		b.mu.Unlock()
	}
	return out, nil
}

func (b *Bridge) ActivityProbe(ctx context.Context, src protocol.HistorySource) (protocol.ActivityRows[capri.ActivityProcess], error) {
	var out protocol.ActivityRows[capri.ActivityProcess]
	if !safeSessionID(src.ID) || src.ID == "." || !filepath.IsAbs(src.Cwd) {
		return out, protocol.ErrInvalid
	}
	events, err := b.sessionRunningTasks(ctx, src.ID, src.Cwd)
	if err != nil {
		return out, err
	}
	for _, e := range events {
		if e.TaskID == "" {
			out.Partial = true
			continue
		}
		out.Items = append(out.Items, capri.ActivityProcess{TaskID: e.TaskID, PID: e.PID, Command: e.Command, Description: e.Description, MonitorDescription: e.MonitorDescription})
	}
	return out, nil
}

func (b *Bridge) ActivityLog(ctx context.Context, src protocol.HistorySource, id string) (*capri.TaskLog, error) {
	if !safeSessionID(src.ID) || src.ID == "." || !filepath.IsAbs(src.Cwd) {
		return nil, protocol.ErrInvalid
	}
	log, err := b.TaskLog(src.ID, src.Cwd, id)
	if !errors.Is(err, ErrTaskLogNotFound) {
		return log, err
	}
	if err := b.pinProcess(ctx); err != nil {
		return nil, err
	}
	defer b.unpinProcess()
	b.mu.Lock()
	s := b.sessions[src.ID]
	resident := s != nil && !s.unloaded
	b.mu.Unlock()
	if !resident {
		return nil, protocol.ErrNotFound
	}
	reply, err := b.TaskList(ctx, src.ID)
	rows, _, err := registryRows(reply, err, "tasks")
	if err != nil {
		return nil, err
	}
	for _, item := range rows {
		row, _ := item.(map[string]any)
		task := activityTask(row)
		if task.TaskID == id && (task.SessionID == "" || task.SessionID == src.ID) {
			return &capri.TaskLog{TaskID: id, Command: task.Command, Description: task.Description, Output: fieldText(row, "output"), Running: task.Running, Completed: !task.Running, Failed: task.Failed, Truncated: row["truncated"] == true}, nil
		}
	}
	return nil, protocol.ErrNotFound
}

func (b *Bridge) KillActivityTask(ctx context.Context, src protocol.HistorySource, id, source string) (capri.TaskKillResult, error) {
	rows, err := b.ActivityTasks(ctx, src)
	if err != nil {
		return capri.TaskKillResult{}, err
	}
	for _, t := range rows.Items {
		if t.TaskID != id {
			continue
		}
		raw, err := b.TaskKill(ctx, src.ID, id, source)
		if err != nil {
			return capri.TaskKillResult{}, err
		}
		data, err := nativeResult(raw)
		if err != nil {
			return capri.TaskKillResult{}, err
		}
		result := capri.TaskKillResult{TaskID: fieldText(data, "taskId", "task_id"), Outcome: fieldText(data, "outcome")}
		owner := fieldText(data, "owner_session_id", "ownerSessionId", "session_id", "sessionId")
		if !result.ValidFor(id) || owner != "" && owner != src.ID {
			return capri.TaskKillResult{}, protocol.ErrConflict
		}
		return result, nil
	}
	if rows.Partial {
		return capri.TaskKillResult{}, protocol.ErrConflict
	}
	return capri.TaskKillResult{TaskID: id, Outcome: capri.TaskNotFound}, nil
}

func (b *Bridge) CancelActivitySubagent(ctx context.Context, src protocol.HistorySource, id string) (map[string]any, error) {
	agents, err := b.ActivitySubagents(ctx, src)
	if err != nil {
		return nil, err
	}
	for _, a := range agents.Items {
		if a.SubagentID == id {
			return b.SubagentCancel(ctx, src.ID, id)
		}
	}
	return nil, protocol.ErrNotFound
}

func (b *Bridge) BackgroundTerminal(ctx context.Context, src protocol.HistorySource, id string) (any, error) {
	return b.XaiCall(ctx, "x.ai/terminal/background", map[string]any{kSessionID: src.ID, "terminalId": id})
}
