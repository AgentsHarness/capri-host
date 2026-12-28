package opencode

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func (d *Driver) listJobs(ctx context.Context, nativeID, kind string) ([]ocJob, error) {
	q := url.Values{}
	q.Set("sessionID", nativeID)
	if kind != "" {
		q.Set("kind", kind)
	}
	var jobs []ocJob
	if err := d.getData(ctx, false, "/api/experimental/job?"+q.Encode(), &jobs); err != nil {
		return nil, mapAPIError(err)
	}
	return jobs, nil
}

func (d *Driver) loadJobsOfflineOK(ctx context.Context, nativeID, kind string) ([]ocJob, bool, error) {
	if _, err := d.endpoint(ctx, false); err == nil {
		jobs, err := d.listJobs(ctx, nativeID, kind)
		return jobs, true, err
	}
	jobs, err := d.sessionJobsSQLite(ctx, nativeID)
	if err != nil {
		return nil, false, err
	}
	if kind == "" {
		return jobs, false, nil
	}
	filtered := make([]ocJob, 0, len(jobs))
	for _, j := range jobs {
		if j.Kind == kind {
			filtered = append(filtered, j)
		}
	}
	return filtered, false, nil
}

func (d *Driver) ReportsHistoricalTasks() bool { return true }

func (d *Driver) ActivityTasks(ctx context.Context, src protocol.HistorySource) (protocol.ActivityRows[capri.ActivityTask], error) {
	var rows protocol.ActivityRows[capri.ActivityTask]
	if src.NativeID == "" {
		return rows, protocol.ErrInvalid
	}
	jobs, online, err := d.loadJobsOfflineOK(ctx, src.NativeID, "")
	if err != nil {
		return rows, err
	}
	// Offline SQLite rows never observe live running state; they may only
	// supplement history, never prove that a background task stopped.
	rows.Partial = !online
	for _, job := range jobs {
		// A stale running row is neither proof of liveness nor a terminal edge.
		if !online && job.Status != "completed" && job.Status != "cancelled" && job.Status != "error" {
			continue
		}
		if job.Kind == "subagent" {
			continue
		}
		taskID := cmp.Or(job.ShellID, job.ID)
		if taskID == "" {
			continue
		}
		cmd := job.Command
		desc := job.Title
		if job.Kind != "shell" {
			cmd = cmp.Or(cmd, job.Kind)
			desc = cmp.Or(desc, job.Path)
		}
		rows.Items = append(rows.Items, capri.ActivityTask{
			TaskID:      taskID,
			SessionID:   src.ID,
			Command:     cmd,
			Description: desc,
			Running:     online && job.Status == "running",
			Failed:      job.Status == "error" || job.Status == "cancelled",
		})
	}
	return rows, nil
}

func (d *Driver) ActivityLog(ctx context.Context, src protocol.HistorySource, taskID string) (*capri.TaskLog, error) {
	if src.NativeID == "" || taskID == "" {
		return nil, protocol.ErrInvalid
	}
	jobs, online, err := d.loadJobsOfflineOK(ctx, src.NativeID, "")
	if err != nil {
		return nil, err
	}
	var matched *ocJob
	for i := range jobs {
		if jobs[i].Kind == "subagent" {
			continue
		}
		if jobs[i].ShellID == taskID || jobs[i].ID == taskID {
			matched = &jobs[i]
			break
		}
	}
	if matched == nil {
		return nil, protocol.ErrNotFound
	}
	if matched.Kind == "shell" && online && matched.ShellID != "" {
		shellID := matched.ShellID
		var info ocShellInfo
		_ = d.getData(ctx, false, withLocation("/api/shell/"+url.PathEscape(shellID), src.Cwd), &info)
		var out ocShellOutput
		if err := d.getData(ctx, false, withLocation("/api/shell/"+url.PathEscape(shellID)+"/output?limit=262144", src.Cwd), &out); err != nil {
			return nil, mapAPIError(err)
		}
		running := matched.Status == "running" || info.Status == "running"
		failed := matched.Status == "error" || matched.Status == "cancelled" || (info.Exit != nil && *info.Exit != 0)
		return &capri.TaskLog{
			TaskID:      taskID,
			Command:     cmp.Or(info.Command, matched.Command),
			Description: matched.Title,
			Output:      out.Output,
			Running:     running,
			Completed:   !running,
			Failed:      failed,
			PID:         info.PID,
			Truncated:   out.Truncated,
		}, nil
	}
	running := online && matched.Status == "running"
	return &capri.TaskLog{
		TaskID:      taskID,
		Command:     cmp.Or(matched.Command, matched.Kind),
		Description: cmp.Or(matched.Title, matched.Path),
		Output:      cmp.Or(matched.Output, matched.Error),
		Running:     running,
		Completed:   !running,
		Failed:      matched.Status == "error" || matched.Status == "cancelled",
	}, nil
}

func (d *Driver) KillActivityTask(ctx context.Context, src protocol.HistorySource, taskID, _ string) (capri.TaskKillResult, error) {
	res := capri.TaskKillResult{TaskID: taskID, Outcome: capri.TaskNotFound}
	if src.NativeID == "" || taskID == "" {
		return res, protocol.ErrInvalid
	}
	jobs, err := d.listJobs(ctx, src.NativeID, "shell")
	if err != nil {
		return res, err
	}
	var matched *ocJob
	for i := range jobs {
		if jobs[i].ShellID == taskID || jobs[i].ID == taskID {
			matched = &jobs[i]
			break
		}
	}
	if matched == nil {
		return res, nil
	}
	if matched.Status != "running" {
		res.Outcome = capri.TaskAlreadyExited
		return res, nil
	}
	if err := d.doJSON(ctx, true, http.MethodPost, "/api/experimental/job/"+url.PathEscape(matched.ID)+"/cancel", object{}, nil); err != nil {
		if matched.ShellID != "" {
			if delErr := d.doJSON(ctx, true, http.MethodDelete, withLocation("/api/shell/"+url.PathEscape(matched.ShellID), src.Cwd), nil, nil); delErr == nil {
				res.Outcome = capri.TaskKilled
				return res, nil
			}
		}
		return res, mapAPIError(err)
	}
	res.Outcome = capri.TaskKilled
	return res, nil
}

func (d *Driver) BackgroundTerminal(ctx context.Context, src protocol.HistorySource, terminalID string) (any, error) {
	if src.NativeID == "" || strings.TrimSpace(terminalID) == "" {
		return nil, protocol.ErrInvalid
	}
	p := d.getPeer(src.NativeID)
	if p == nil {
		return nil, protocol.ErrNotFound
	}
	p.mu.Lock()
	if _, alreadyBg := p.bgTasks[terminalID]; alreadyBg {
		p.mu.Unlock()
		return object{"ok": true, "terminalId": terminalID}, nil
	}
	active := p.tools[terminalID] != nil || (p.shellTurn != "" && terminalID == "shell-"+p.shellTurn)
	if !active {
		for _, meta := range p.tools {
			if meta.shellID != "" && meta.shellID == terminalID {
				active = true
				break
			}
		}
	}
	p.mu.Unlock()
	if !active {
		return nil, protocol.ErrNotFound
	}
	if err := d.doJSON(ctx, true, http.MethodPost, "/api/session/"+url.PathEscape(src.NativeID)+"/background", object{}, nil); err != nil {
		return nil, mapAPIError(err)
	}
	return object{"ok": true, "terminalId": terminalID}, nil
}

func (d *Driver) ActivitySubagents(ctx context.Context, src protocol.HistorySource) (protocol.ActivityRows[capri.ActivitySubagent], error) {
	var rows protocol.ActivityRows[capri.ActivitySubagent]
	if src.NativeID == "" {
		return rows, protocol.ErrInvalid
	}
	if _, err := d.endpoint(ctx, false); err != nil {
		if errors.Is(err, errServerNotRunning) {
			return rows, nil
		}
		return rows, mapAPIError(err)
	}
	jobs, err := d.listJobs(ctx, src.NativeID, "subagent")
	if err != nil {
		return rows, err
	}
	for _, job := range jobs {
		if job.Status != "running" || job.ChildSessionID == "" {
			continue
		}
		d.registerChild(job.ChildSessionID, src.NativeID)
		canMsg := true
		rows.Items = append(rows.Items, capri.ActivitySubagent{
			SubagentID:       job.ChildSessionID,
			ParentSessionID:  src.ID,
			SubagentType:     job.Agent,
			Description:      job.Description,
			TaskPreview:      job.Title,
			StartedAtEpochMs: job.Time.Started,
			CanMessage:       &canMsg,
		})
	}
	return rows, nil
}

func (d *Driver) verifyChildSession(ctx context.Context, parentNativeID, childID string) (*ocJob, error) {
	if childID == "" || childID == parentNativeID {
		return nil, protocol.ErrInvalid
	}
	jobs, _ := d.listJobs(ctx, parentNativeID, "subagent")
	for i := range jobs {
		if jobs[i].ChildSessionID == childID || jobs[i].ID == childID {
			return &jobs[i], nil
		}
	}
	var sess ocSessionInfo
	if err := d.getData(ctx, false, "/api/session/"+url.PathEscape(childID), &sess); err != nil {
		return nil, mapAPIError(err)
	}
	if sess.ParentID != parentNativeID {
		return nil, protocol.ErrNotFound
	}
	return nil, nil
}

func (d *Driver) CancelActivitySubagent(ctx context.Context, src protocol.HistorySource, subagentID string) (map[string]any, error) {
	job, err := d.verifyChildSession(ctx, src.NativeID, subagentID)
	if err != nil {
		return nil, err
	}
	childID := subagentID
	if job != nil && job.ChildSessionID != "" {
		childID = job.ChildSessionID
	}
	if job != nil && job.ID != "" {
		_ = d.doJSON(ctx, true, http.MethodPost, "/api/experimental/job/"+url.PathEscape(job.ID)+"/cancel", object{}, nil)
	}
	if err := d.doJSON(ctx, true, http.MethodPost, "/api/session/"+url.PathEscape(childID)+"/interrupt", object{}, nil); err != nil {
		return nil, mapAPIError(err)
	}
	return object{"ok": true, "subagentId": subagentID}, nil
}

func (d *Driver) MessageActivitySubagent(ctx context.Context, src protocol.HistorySource, payload capri.SubagentMessagePayload) (map[string]any, error) {
	childID := strings.TrimSpace(payload.AgentAddress)
	job, err := d.verifyChildSession(ctx, src.NativeID, childID)
	if err != nil {
		return nil, err
	}
	if job != nil && job.ChildSessionID != "" {
		childID = job.ChildSessionID
	}
	var parts []string
	for _, raw := range payload.Content {
		switch item := raw.(type) {
		case string:
			parts = append(parts, item)
		case map[string]any:
			if t, ok := item["text"].(string); ok && t != "" {
				parts = append(parts, t)
			}
		}
	}
	text := strings.TrimSpace(strings.Join(parts, "\n"))
	if text == "" {
		return nil, protocol.ErrInvalid
	}
	delivery := "steer"
	if payload.Queue {
		delivery = "queue"
	}
	if err := d.postData(ctx, "/api/session/"+url.PathEscape(childID)+"/prompt", object{"text": text, "delivery": delivery}, nil); err != nil {
		return nil, mapAPIError(err)
	}
	return object{"ok": true, "subagentId": childID}, nil
}

func (d *Driver) latestChildReply(ctx context.Context, childID string) string {
	var page struct {
		Data []ocMessage `json:"data"`
	}
	if err := d.doJSON(ctx, false, http.MethodGet, "/api/session/"+url.PathEscape(childID)+"/message?order=desc&limit=10", nil, &page); err != nil {
		msgs, sqlErr := d.fetchMessagesSQLite(ctx, childID)
		if sqlErr != nil {
			return ""
		}
		for i := len(msgs) - 1; i >= 0; i-- {
			page.Data = append(page.Data, msgs[i])
		}
	}
	for _, m := range page.Data {
		if m.Type != "assistant" {
			continue
		}
		var parts []string
		for _, raw := range m.Content {
			var part ocAssistantPart
			if json.Unmarshal(raw, &part) == nil && part.Type == "text" && strings.TrimSpace(part.Text) != "" {
				parts = append(parts, part.Text)
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, "\n")
		}
	}
	return ""
}
