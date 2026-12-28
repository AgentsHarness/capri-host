package rpc

import (
	"context"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

const harnessActivityPrefix = "_capri/activity/"

// Reads and actions share the exact existing attachment. In particular, an
// activity refresh must never create a DSH process or resume a session.
func (driver *Driver) activityCall(ctx context.Context, src protocol.HistorySource, action string, params object) (object, error) {
	if driver.Kind != "dsh" {
		return nil, protocol.ErrUnsupported
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	connection, err := driver.harnessPeer(src)
	if err != nil {
		return nil, err
	}
	params["sessionId"] = connection.id
	result, err := call(connection.client, ctx, harnessActivityPrefix+action, params)
	if err != nil {
		return nil, err
	}
	current, err := driver.harnessPeer(src)
	if err != nil || current != connection || result["sessionId"] != connection.id {
		return nil, protocol.ErrConflict
	}
	if result["unsupported"] == true {
		return nil, protocol.ErrUnsupported
	}
	if result["missing"] == true {
		return nil, protocol.ErrNotFound
	}
	return result, nil
}

func harnessTask(raw object, nativeID, publicID string) (capri.ActivityTask, bool) {
	running, known := raw["running"].(bool)
	row := capri.ActivityTask{
		SessionID: publicID, TaskID: stdio.Text(raw["taskId"]), Running: running,
		Command: stdio.Text(raw["command"]), Description: stdio.Text(raw["description"]), Failed: raw["failed"] == true,
	}
	return row, known && row.TaskID != "" && raw["sessionId"] == nativeID && !(running && row.Failed)
}

func harnessSubagent(raw object, nativeID, publicID string) (capri.ActivitySubagent, bool) {
	// DSH has no public history session for a child. Its operation ID names
	// one live run, and never substitutes for a Capri child session ID.
	row := capri.ActivitySubagent{
		ParentSessionID: publicID, SubagentID: stdio.Text(raw["subagentId"]),
		SubagentType: stdio.Text(raw["subagentType"]), Description: stdio.Text(raw["description"]),
		TaskPreview: protocol.BranchPreview(stdio.Text(raw["taskPreview"])),
	}
	if canMessage, ok := raw["canMessage"].(bool); ok {
		row.CanMessage = &canMessage
	}
	if started, ok := raw["startedAtEpochMs"].(float64); ok && started > 0 {
		row.StartedAtEpochMs = int64(started)
	}
	if elapsed, ok := raw["durationMs"].(float64); ok && elapsed >= 0 {
		duration := int64(elapsed)
		row.DurationMs = &duration
	}
	return row, row.SubagentID != "" && raw["parentSessionId"] == nativeID
}

func activityRows[T any](ctx context.Context, driver *Driver, src protocol.HistorySource, action string, decode func(object, string, string) (T, bool)) (protocol.ActivityRows[T], error) {
	var rows protocol.ActivityRows[T]
	result, err := driver.activityCall(ctx, src, action, object{})
	if err != nil {
		return rows, err
	}
	items, ok := result["items"].([]any)
	if !ok {
		return rows, protocol.ErrConflict
	}
	rows.Partial = result["partial"] == true
	for _, item := range items {
		row, valid := decode(stdio.Map(item), src.NativeID, src.ID)
		if !valid {
			rows.Partial = true
			continue
		}
		rows.Items = append(rows.Items, row)
	}
	return rows, nil
}

// Only AGY reads the task logs. DSH can evict finished jobs and Codex
// only lists live terminals.
func (driver *Driver) ReportsHistoricalTasks() bool {
	return driver.Kind == "agy"
}

func (driver *Driver) ActivityTasks(ctx context.Context, src protocol.HistorySource) (protocol.ActivityRows[capri.ActivityTask], error) {
	if driver.Kind == "agy" {
		return driver.agyTasks(ctx, src)
	}
	if driver.Kind == "codex" {
		return driver.codexTasks(ctx, src)
	}
	return activityRows(ctx, driver, src, capri.TaskList, harnessTask)
}

func (driver *Driver) ActivitySubagents(ctx context.Context, src protocol.HistorySource) (protocol.ActivityRows[capri.ActivitySubagent], error) {
	if driver.Kind == "agy" {
		return driver.agySubagents(ctx, src)
	}
	if driver.Kind == "codex" {
		return driver.codexChildren(ctx, src)
	}
	return activityRows(ctx, driver, src, capri.SubagentList, harnessSubagent)
}

func (driver *Driver) ActivityProbe(ctx context.Context, src protocol.HistorySource) (protocol.ActivityRows[capri.ActivityProcess], error) {
	if driver.Kind == "agy" {
		return driver.agyProbe(ctx, src)
	}
	return protocol.ActivityRows[capri.ActivityProcess]{}, protocol.ErrUnsupported
}

func (driver *Driver) ActivityLog(ctx context.Context, src protocol.HistorySource, id string) (*capri.TaskLog, error) {
	if id == "" {
		return nil, protocol.ErrInvalid
	}
	if driver.Kind == "agy" {
		return driver.agyTaskLog(ctx, src, id)
	}
	if driver.Kind == "codex" {
		return driver.codexTaskLog(ctx, src, id)
	}
	result, err := driver.activityCall(ctx, src, capri.TaskOutput, object{"taskId": id})
	if err != nil {
		return nil, err
	}
	task, ok := harnessTask(result, src.NativeID, src.ID)
	output, hasOutput := result["output"].(string)
	if !ok || task.TaskID != id || !hasOutput {
		return nil, protocol.ErrConflict
	}
	return &capri.TaskLog{
		TaskID: id, Command: task.Command, Description: task.Description, Output: output,
		Running: task.Running, Completed: !task.Running, Failed: task.Failed, Truncated: result["truncated"] == true,
	}, nil
}

func (driver *Driver) KillActivityTask(ctx context.Context, src protocol.HistorySource, id, source string) (capri.TaskKillResult, error) {
	var killed capri.TaskKillResult
	if id == "" || source != "" && source != capri.TaskKillClientUI && source != capri.TaskKillTeardown {
		return killed, protocol.ErrInvalid
	}
	if driver.Kind == "codex" {
		return driver.stopCodexTask(ctx, src, id)
	}
	result, err := driver.activityCall(ctx, src, capri.TaskKill, object{"taskId": id, "source": source})
	if err != nil {
		return killed, err
	}
	killed = capri.TaskKillResult{TaskID: stdio.Text(result["taskId"]), Outcome: stdio.Text(result["outcome"])}
	if !killed.ValidFor(id) {
		return capri.TaskKillResult{}, protocol.ErrConflict
	}
	return killed, nil
}

func (driver *Driver) CancelActivitySubagent(ctx context.Context, src protocol.HistorySource, id string) (object, error) {
	if id == "" {
		return nil, protocol.ErrInvalid
	}
	if driver.Kind == "codex" {
		return driver.controlCodexChild(ctx, src, id, nil)
	}
	result, err := driver.activityCall(ctx, src, capri.SubagentCancel, object{"subagentId": id})
	if err != nil {
		return nil, err
	}
	if result["subagentId"] != id || result["accepted"] != true {
		return nil, protocol.ErrConflict
	}
	return object{"accepted": true}, nil
}

func (driver *Driver) MessageActivitySubagent(ctx context.Context, src protocol.HistorySource, payload capri.SubagentMessagePayload) (object, error) {
	if payload.AgentAddress == "" || len(payload.Content) == 0 {
		return nil, protocol.ErrInvalid
	}
	if driver.Kind == "codex" {
		return driver.controlCodexChild(ctx, src, payload.AgentAddress, &payload)
	}
	params := object{"subagentId": payload.AgentAddress, "content": payload.Content, "queue": payload.Queue}
	if deadline, ok := ctx.Deadline(); ok {
		params["timeoutMs"] = max(1, time.Until(deadline).Milliseconds())
	}
	result, err := driver.activityCall(ctx, src, capri.SubagentMessage, params)
	if err != nil {
		return nil, err
	}
	messageID := stdio.Text(result["messageId"])
	if result["subagentId"] != payload.AgentAddress || messageID == "" {
		return nil, protocol.ErrConflict
	}
	return object{"messageId": messageID}, nil
}

func (connection *peer) harnessActivity(method string, params object) {
	if connection.sink.Emit == nil || params["sessionId"] != connection.id || connection.id == "" || connection.publicID == "" {
		return
	}
	kind, ok := strings.CutPrefix(method, harnessActivityPrefix)
	if !ok {
		return
	}
	if kind == "resources" {
		connection.resources.Store(params["busy"] == true)
		return
	}
	event := protocol.Event{Type: protocol.Kind(kind)}
	switch event.Type {
	case protocol.TaskBackgrounded, protocol.TaskCompleted:
		task, ok := harnessTask(params, connection.id, connection.publicID)
		if !ok || task.Running != (event.Type == protocol.TaskBackgrounded) {
			return
		}
		event.Task = &task
	case protocol.SubagentSpawned, protocol.SubagentProgress, protocol.SubagentFinished:
		agent, ok := harnessSubagent(params, connection.id, connection.publicID)
		if !ok {
			return
		}
		event.Subagent = &agent
		if event.Type == protocol.SubagentFinished {
			event.Text = stdio.Text(params["output"])
			event.SubagentStatus = stdio.Text(params["status"])
			switch event.SubagentStatus {
			case "completed", "cancelled", "failed":
			default:
				return
			}
		}
	default:
		return
	}
	connection.sink.Emit(event)
}
