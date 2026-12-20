package rpc

import (
	"cmp"
	"context"
	"crypto/rand"
	"fmt"
	"maps"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Activity belongs to the live app-server. Never start a new process or
// take over another client's writer when refreshing the activity strip.
func (d *Driver) codexActivityPeer(ctx context.Context, src protocol.HistorySource) (*peer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if src.NativeID == "" {
		return nil, protocol.ErrUnsupported
	}
	return d.attachedPeer(src)
}

func (p *peer) codexTerminals(ctx context.Context, src protocol.HistorySource) ([]object, error) {
	items, err := codexPages(ctx, p.client, "thread/backgroundTerminals/list", object{"threadId": p.id})
	if err != nil {
		return nil, err
	}
	if current, _ := p.driver.attachedPeer(src); current != p {
		return nil, protocol.ErrConflict
	}
	for _, item := range items {
		if stdio.Text(item["processId"]) == "" || stdio.Text(item["itemId"]) == "" {
			return nil, protocol.ErrConflict
		}
	}
	return items, nil
}

func (d *Driver) codexTasks(ctx context.Context, src protocol.HistorySource) (protocol.ActivityRows[capri.ActivityTask], error) {
	var rows protocol.ActivityRows[capri.ActivityTask]
	p, err := d.codexActivityPeer(ctx, src)
	if err != nil {
		return rows, err
	}
	p.codex.terminalWatch.read.Lock()
	defer p.codex.terminalWatch.read.Unlock()
	items, err := p.codexTerminals(ctx, src)
	if err != nil {
		return rows, err
	}
	live := make(map[string]capri.ActivityTask, len(items))
	for _, item := range items {
		task := capri.ActivityTask{
			TaskID: stdio.Text(item["processId"]), ToolCallID: stdio.Text(item["itemId"]),
			SessionID: src.ID, Command: stdio.Text(item["command"]), Running: true,
		}
		live[task.TaskID] = task
		rows.Items = append(rows.Items, task)
	}
	// Codex only lists live terminals. Supply an explicit terminal edge for
	// previously observed entries, and only after a complete paginated read.
	var events []protocol.Event
	p.mu.Lock()
	previous := p.codex.terminals
	for id, task := range live {
		if old, ok := previous[id]; !ok {
			events = append(events, protocol.Event{Type: protocol.TaskBackgrounded, Task: &task})
		} else if old.Failed {
			// A confirmed termination can take another poll to leave the registry.
			task.Failed = true
			live[id] = task
		}
	}
	for id, task := range previous {
		if _, ok := live[id]; ok {
			continue
		}
		task.Running = false
		event := protocol.Event{Type: protocol.TaskCompleted, Task: &task}
		if log := p.codex.terminalLogs[id]; log != nil {
			event.Text = string(log.output)
			task.Failed = task.Failed || log.failed
			delete(p.codex.terminalLogs, id)
		}
		rows.Items = append(rows.Items, task)
		events = append(events, event)
	}
	p.codex.terminals = live
	p.mu.Unlock()
	if len(live) > 0 {
		p.watchCodexActivity(&p.codex.terminalWatch, false)
	}
	if p.sink.Emit != nil {
		for _, event := range events {
			p.sink.Emit(event)
		}
	}
	return rows, nil
}

func (d *Driver) stopCodexTask(ctx context.Context, src protocol.HistorySource, id string) (capri.TaskKillResult, error) {
	result := capri.TaskKillResult{TaskID: id, Outcome: capri.TaskNotFound}
	p, err := d.codexActivityPeer(ctx, src)
	if err != nil {
		return result, err
	}
	p.codex.terminalWatch.read.Lock()
	defer p.codex.terminalWatch.read.Unlock()
	items, err := p.codexTerminals(ctx, src)
	if err != nil {
		return result, err
	}
	for _, item := range items {
		if item["processId"] != id {
			continue
		}
		reply, err := p.threadCall(ctx, "thread/backgroundTerminals/terminate", object{"processId": id})
		if err != nil {
			return result, err
		}
		stopped, ok := reply["terminated"].(bool)
		if !ok {
			return result, protocol.ErrConflict
		}
		result.Outcome = capri.TaskAlreadyExited
		if stopped {
			result.Outcome = capri.TaskKilled
			p.codexTerminated(id)
		}
		break
	}
	return result, nil
}

// The registry reports only live processes and supplies no exit code.
// Serialize termination with reads so a killed process cannot look successful.
func (p *peer) codexTerminated(processID string) {
	p.mu.Lock()
	for id, task := range p.codex.terminals {
		if processID == "" || id == processID {
			task.Failed = true
			p.codex.terminals[id] = task
		}
	}
	p.mu.Unlock()
	p.watchCodexActivity(&p.codex.terminalWatch, true)
}

func (d *Driver) codexTaskLog(ctx context.Context, src protocol.HistorySource, id string) (*capri.TaskLog, error) {
	p, err := d.codexActivityPeer(ctx, src)
	if err != nil {
		return nil, err
	}
	terminals, err := p.codexTerminals(ctx, src)
	if err != nil {
		return nil, err
	}
	for _, terminal := range terminals {
		if terminal["processId"] != id {
			continue
		}
		log := &capri.TaskLog{TaskID: id, Command: stdio.Text(terminal["command"]), Running: true}
		var metrics []string
		if pid := number(terminal["osPid"]); pid > 0 {
			metrics = append(metrics, fmt.Sprintf("PID %d", pid))
		}
		if cpu, ok := terminal["cpuPercent"].(float64); ok {
			metrics = append(metrics, fmt.Sprintf("CPU %.1f%%", cpu))
		}
		if rss := number(terminal["rssKb"]); rss > 0 {
			metrics = append(metrics, fmt.Sprintf("%d KiB", rss))
		}
		log.Description = strings.Join(metrics, " · ")
		p.mu.Lock()
		if tail := p.codex.terminalLogs[id]; tail != nil && tail.itemID == terminal["itemId"] {
			log.Output, log.Truncated = string(tail.output), tail.truncated
		}
		p.mu.Unlock()
		if log.Output != "" {
			return log, nil
		}
		log.Output = log.Description
		// A terminal may still be running after the corresponding item settled.
		// Read the native output snapshot if it is in the latest page.
		page, err := call(p.client, ctx, "thread/items/list", object{"threadId": p.id, "sortDirection": "desc", "limit": 50, "deferImages": true})
		if err == nil {
			for _, entry := range stdio.List(page["data"]) {
				item := stdio.Map(stdio.Map(entry)["item"])
				if item["type"] == "commandExecution" && item["id"] == terminal["itemId"] {
					if output := stdio.Text(item["aggregatedOutput"]); output != "" {
						log.Output = output
					}
					break
				}
			}
		}
		return log, nil
	}
	return nil, protocol.ErrNotFound
}

func (d *Driver) codexChildren(ctx context.Context, src protocol.HistorySource) (protocol.ActivityRows[capri.ActivitySubagent], error) {
	var rows protocol.ActivityRows[capri.ActivitySubagent]
	p, err := d.codexActivityPeer(ctx, src)
	if err != nil {
		return rows, err
	}
	p.codex.childWatch.read.Lock()
	defer p.codex.childWatch.read.Unlock()
	p.mu.Lock()
	spawns := maps.Clone(p.codex.childSpawns)
	p.mu.Unlock()
	threads, err := codexPages(ctx, p.client, "thread/list", object{"parentThreadId": p.id, "sourceKinds": []string{"subAgentThreadSpawn"}, "useStateDbOnly": true})
	if err != nil {
		return rows, err
	}
	if current, _ := d.attachedPeer(src); current != p {
		return rows, protocol.ErrConflict
	}
	verified := make(map[string]bool, len(threads))
	for _, thread := range threads {
		id := stdio.Text(thread["id"])
		if id == "" || id == p.id || thread["parentThreadId"] != p.id || verified[id] {
			return rows, protocol.ErrConflict
		}
		verified[id] = true
	}
	live := make(map[string]capri.ActivitySubagent)
	var started []capri.ActivitySubagent
	p.mu.Lock()
	previous := p.codex.children
	if previous == nil {
		previous = make(map[string]capri.ActivitySubagent)
	}
	for _, thread := range threads {
		id := stdio.Text(thread["id"])
		active := stdio.Map(thread["status"])["type"] == "active"
		prompt, spawned := spawns[id]
		if !active && !spawned {
			continue
		}
		old, known := previous[id]
		row := capri.ActivitySubagent{
			SubagentID: id, ParentSessionID: src.ID, SubagentType: stdio.Text(thread["agentRole"]),
			Description:      cmp.Or(stdio.Text(thread["agentNickname"]), stdio.Text(thread["name"]), stdio.Text(thread["preview"])),
			StartedAtEpochMs: number(thread["createdAt"]) * 1000,
			TaskPreview:      cmp.Or(prompt, old.TaskPreview, protocol.BranchPreview(stdio.Text(thread["preview"]))),
			CanMessage:       new(thread["canAcceptDirectInput"] != false),
		}
		if !known {
			started = append(started, row)
		}
		if active {
			live[id] = row
			rows.Items = append(rows.Items, row)
		} else {
			previous[id] = row
		}
	}
	for id := range spawns {
		delete(p.codex.childSpawns, id)
		if !verified[id] {
			delete(p.codex.childStatus, id)
		}
	}
	finishes := make(map[string]codexChildFinish)
	for id := range previous {
		if _, running := live[id]; !running {
			finishes[id] = p.codex.childStatus[id]
			delete(p.codex.childStatus, id)
		}
	}
	p.codex.children = live
	p.mu.Unlock()
	if len(live) > 0 {
		p.watchCodexActivity(&p.codex.childWatch, false)
	}
	if p.sink.Emit == nil {
		return rows, nil
	}
	for _, row := range started {
		p.sink.Emit(protocol.Event{Type: protocol.SubagentSpawned, Subagent: &row})
	}
	for id, finish := range finishes {
		row := previous[id]
		if verified[id] && finish.status == "" {
			finish = p.latestCodexChildResult(ctx, id, finish.turnID)
		}
		if finish.status == "completed" && finish.output == "" && finish.turnID != "" {
			finish.output = p.codexChildOutput(ctx, id, finish.turnID)
		}
		p.sink.Emit(protocol.Event{Type: protocol.SubagentFinished, Subagent: &row,
			SubagentStatus: cmp.Or(finish.status, "failed"), Text: finish.output})
	}
	return rows, nil
}

func (p *peer) latestCodexChildResult(ctx context.Context, id, turnID string) codexChildFinish {
	page, err := call(p.client, ctx, "thread/turns/list", object{
		"threadId": id, "sortDirection": "desc", "limit": 1, "itemsView": "summary",
	})
	turns := stdio.List(page["data"])
	if err != nil || len(turns) != 1 {
		return codexChildFinish{}
	}
	finish := codexChildResult(stdio.Map(turns[0]))
	if finish.turnID == "" || turnID != "" && finish.turnID != turnID {
		return codexChildFinish{}
	}
	return finish
}

// Return only the final reply from the exact completed turn. Earlier turns,
// inherited context, commentary and tool output stay in the native thread.
func (p *peer) codexChildOutput(ctx context.Context, id, turnID string) string {
	page, err := call(p.client, ctx, "thread/items/list", object{
		"threadId": id, "turnId": turnID, "sortDirection": "desc", "limit": 20, "deferImages": true,
	})
	if err != nil {
		return ""
	}
	for _, raw := range stdio.List(page["data"]) {
		entry := stdio.Map(raw)
		item := stdio.Map(entry["item"])
		if entry["turnId"] == turnID && item["type"] == "agentMessage" && item["phase"] != "commentary" {
			return stdio.Text(item["text"])
		}
	}
	return ""
}

func (d *Driver) controlCodexChild(ctx context.Context, src protocol.HistorySource, id string, message *capri.SubagentMessagePayload) (object, error) {
	p, err := d.codexActivityPeer(ctx, src)
	if err != nil {
		return nil, err
	}
	if id == p.id || id == "" {
		return nil, protocol.ErrInvalid
	}
	result, err := call(p.client, ctx, "thread/read", object{"threadId": id})
	if err != nil {
		return nil, err
	}
	thread := stdio.Map(result["thread"])
	if thread["parentThreadId"] != p.id || thread["id"] != id || stdio.Map(thread["status"])["type"] != "active" {
		return nil, protocol.ErrNotFound
	}
	page, err := call(p.client, ctx, "thread/turns/list", object{"threadId": id, "sortDirection": "desc", "limit": 1})
	if err != nil {
		return nil, err
	}
	turns := stdio.List(page["data"])
	if len(turns) != 1 || stdio.Map(turns[0])["status"] != "inProgress" {
		return nil, protocol.ErrConflict
	}
	turn := stdio.Text(stdio.Map(turns[0])["id"])
	if current, _ := d.attachedPeer(src); turn == "" || current != p {
		return nil, protocol.ErrConflict
	}
	if message == nil {
		_, err = call(p.client, ctx, "turn/interrupt", object{"threadId": id, "turnId": turn})
		return object{"accepted": err == nil}, err
	}
	if thread["canAcceptDirectInput"] == false {
		return nil, protocol.ErrUnsupported
	}
	var prompt protocol.Prompt
	for _, block := range message.Content {
		item := stdio.Map(block)
		if item["type"] != "text" && item["type"] != "image" {
			return nil, protocol.ErrInvalid
		}
		prompt.Blocks = append(prompt.Blocks, item)
	}
	input, err := p.codexInput(ctx, prompt)
	if err != nil {
		return nil, err
	}
	messageID := rand.Text()
	params := object{"threadId": id, "input": input, "clientUserMessageId": messageID}
	if message.Queue {
		reply, err := call(p.client, ctx, "thread/queue/add", params)
		if err != nil {
			return nil, err
		}
		if stdio.Map(reply["queuedSubmission"])["clientUserMessageId"] != messageID {
			return nil, protocol.ErrConflict
		}
	} else {
		params["expectedTurnId"] = turn
		reply, err := call(p.client, ctx, "turn/steer", params)
		if err != nil {
			return nil, err
		}
		if reply["turnId"] != turn {
			return nil, protocol.ErrConflict
		}
	}
	return object{"messageId": messageID}, nil
}
