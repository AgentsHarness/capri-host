package rpc

import (
	"context"
	"strings"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// A private peer watches only its own conversation. The public driver's
// registry reads use the same native files, including after a Host restart.
func (p *peer) startAGYActivity(ctx context.Context, resume bool) {
	src := protocol.HistorySource{ID: p.publicID, NativeID: p.id, Cwd: p.cwd}
	seen := agyRuns{}
	if resume {
		// Suppress terminal events already delivered by history replay.
		_, running := p.driver.agyChanges(ctx, src, seen, true)
		p.resources.Store(running)
	}
	p.agyWake = make(chan struct{}, 1)
	// Open's deadline ends after setup, and the ACP process may outlive this peer.
	watch, stop := context.WithCancel(context.Background())
	p.agyCancel = stop
	p.agyDone = make(chan struct{})
	go func() {
		defer close(p.agyDone)
		defer stop()
		var tick <-chan time.Time
		if resume {
			tick = time.After(time.Second)
		}
		var until time.Time
		for {
			select {
			case <-watch.Done():
				return
			case <-p.Done():
				return
			case <-p.agyWake:
				// A tool notification can precede the native log by several seconds.
				until = time.Now().Add(4 * time.Second)
			case <-tick:
			}
			ctx, cancel := context.WithTimeout(watch, 2*time.Second)
			events, running := p.driver.agyChanges(ctx, src, seen, false)
			cancel()
			if watch.Err() != nil {
				return
			}
			if running {
				until = time.Now().Add(4 * time.Second)
			}
			p.resources.Store(running)
			for _, event := range events {
				p.sink.Emit(event)
			}
			tick = nil
			p.mu.Lock()
			pending := p.dshBudget != nil && len(p.tools) > 0
			p.mu.Unlock()
			if running || pending || time.Now().Before(until) {
				tick = time.After(750 * time.Millisecond)
			}
		}
	}()
}

type agyRun struct {
	running bool
	steps   int
	callID  string
}

type agyRuns map[string]agyRun

// A successful invoke_subagent call only acknowledges creation. The
// child's own run status controls completion, independently of the turn.
func (d *Driver) agyChanges(ctx context.Context, src protocol.HistorySource, seen agyRuns, baseline bool) ([]protocol.Event, bool) {
	a, err := d.openAGYActivity(ctx, src)
	if err != nil {
		return nil, false
	}
	defer a.close()
	var events []protocol.Event
	var finished []agyChild
	taskFinished := false
	running := false
	tasks, err := a.tasks(ctx, seen)
	if err == nil {
		changed := tasks.Items[:0]
		for _, task := range tasks.Items {
			running = running || task.Running
			state, known := seen[task.TaskID]
			if !known || state.running != task.Running {
				changed = append(changed, task)
			}
		}
		if len(changed) > 0 && !baseline {
			a.labelTasks(ctx, changed)
		}
		for _, task := range changed {
			_, known := seen[task.TaskID]
			seen[task.TaskID] = agyRun{running: task.Running}
			if baseline {
				continue
			}
			if !known {
				started := task
				started.Running, started.Failed = true, false
				events = append(events, protocol.Event{Type: protocol.TaskBackgrounded, Task: &started})
			}
			if !task.Running {
				taskFinished = true
				name := strings.TrimPrefix(task.TaskID, src.NativeID+"/")
				output, _, _ := agyRead(a.root, "tasks/"+name+".log", -32768)
				events = append(events, protocol.Event{Type: protocol.TaskCompleted, Task: &task, Text: string(output)})
			}
		}
	}
	children, err := a.children(ctx, false)
	if err == nil {
		for _, child := range children {
			state, known := seen[child.SubagentID]
			active := child.status == ""
			running = running || active
			if known && state.running == active && (!active || state.steps == child.steps) {
				continue
			}
			next := agyRun{running: active, steps: child.steps}
			if !baseline {
				next.callID = a.childDetails(ctx, &child)
				if !known || active {
					kind := protocol.SubagentSpawned
					if known && state.running {
						kind = protocol.SubagentProgress
					}
					events = append(events, protocol.Event{Type: kind, Subagent: &child.ActivitySubagent})
				}
				if !active {
					finished = append(finished, child)
				}
			}
			seen[child.SubagentID] = next
		}
	}
	if len(finished) > 0 || taskFinished {
		a.results(ctx, finished, seen)
	}
	for _, child := range finished {
		events = append(events, protocol.Event{Type: protocol.SubagentFinished, Subagent: &child.ActivitySubagent, SubagentStatus: child.status, Text: child.output})
	}
	return events, running
}

// session/load merges the original ACP calls and their results. Keep both
// activity events beside the matching call, without replacing its details.
func (d *Driver) replayAGYActivity(ctx context.Context, src protocol.HistorySource, rows []object) []object {
	seen := agyRuns{}
	events, _ := d.agyChanges(ctx, src, seen, false)
	if len(events) == 0 || len(rows) == 0 {
		return rows
	}
	byCall := map[string]int{}
	for i, row := range rows {
		up := stdio.Map(stdio.Map(row["params"])["update"])
		if up["sessionUpdate"] != "tool_call" {
			continue
		}
		if id := stdio.Text(up["toolCallId"]); id != "" {
			byCall[id] = i
		}
	}
	after := map[int][]object{}
	for _, event := range events {
		var id string
		if event.Task != nil {
			id = event.Task.TaskID
			event.Task.ToolCallID = seen[id].callID
		} else {
			id = event.Subagent.SubagentID
		}
		index, ok := byCall[seen[id].callID]
		if !ok {
			index = max(0, len(rows)-2)
		}
		params := stdio.Map(rows[index]["params"])
		update := protocol.ActivityUpdate(src.ID, event)
		ts := rows[index]["timestamp"]
		if ts == nil {
			ts = 0
		}
		after[index] = append(after[index], object{"method": "session/update", "timestamp": ts, "params": object{"sessionId": src.ID, "update": update, "_meta": params["_meta"]}})
	}
	result := make([]object, 0, len(rows)+len(events))
	for i, row := range rows {
		result = append(result, row)
		result = append(result, after[i]...)
	}
	return result
}
