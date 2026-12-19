package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"sync"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func setActivityCapabilities(d protocol.Driver, available bool, caps map[string]bool) {
	_, tasks := d.(protocol.TaskRegistry)
	_, agents := d.(protocol.SubagentRegistry)
	_, probe := d.(protocol.TaskProber)
	_, output := d.(protocol.TaskLogger)
	_, kill := d.(protocol.TaskKiller)
	_, cancel := d.(protocol.SubagentCanceller)
	_, message := d.(protocol.SubagentMessenger)
	_, background := d.(protocol.TerminalBackgrounder)
	for key, implements := range map[string]bool{
		capri.TaskList: tasks, capri.SubagentList: agents, capri.TaskProbe: probe,
		capri.TaskOutput: output, capri.TaskKill: kill, capri.SubagentCancel: cancel,
		capri.TerminalBackground: background, capri.SubagentMessage: message,
	} {
		caps[key] = available && implements && caps[key]
	}
}

type activityKey struct {
	source     protocol.HistorySource
	runtimeID  string
	generation uint64
	done       <-chan struct{}
}

type activityRead struct {
	done   chan struct{}
	result capri.Activity
	err    error
}

// Use the actual session's source, never a user-selected driver. In
// particular a read from a guest must not focus the provider's active tab.
func (m *Manager) activityTarget(req capri.ActivityRequest, readStored bool) (activityKey, error) {
	var key activityKey
	id := req.SessionID
	if id == "" {
		return key, protocol.ErrInvalid
	}
	owner, err := m.owner(id, readStored)
	if err != nil {
		return key, err
	}
	if current := owner.current; current != nil {
		current.mu.Lock()
		defer current.mu.Unlock()
		if current.closed {
			return key, missing
		}
		key.source = current.record.source(0)
		key.runtimeID, key.generation = current.record.Runtime, current.generation
	} else {
		key.runtimeID = owner.store.Info().ID
		key.source = protocol.HistorySource{ID: id, NativeID: id, Cwd: req.Cwd}
		if row := owner.state(); row != nil {
			key.source.Cwd = row.Cwd
			if n, ok := owner.store.(interface{ SessionDone(string) <-chan struct{} }); ok {
				key.done = n.SessionDone(id)
				if key.done == nil {
					return key, missing
				}
			}
		} else if store, ok := owner.store.(protocol.StoredActivity); !readStored || !ok || !store.HasStoredActivity(id, req.Cwd) {
			return key, missing
		}
	}
	if req.RuntimeID != "" && req.RuntimeID != key.runtimeID || req.Cwd != "" && req.Cwd != key.source.Cwd {
		return key, missing
	}
	return key, nil
}

func activityCapabilities(d protocol.Driver) map[string]bool {
	info := d.Info()
	caps := map[string]bool{}
	maps.Copy(caps, info.Capabilities)
	setActivityCapabilities(d, info.Available, caps)
	return caps
}

func (m *Manager) SessionActivity(ctx context.Context, req capri.ActivityRequest) (capri.Activity, error) {
	key, err := m.activityTarget(req, true)
	if err != nil {
		return capri.Activity{}, err
	}
	driver := m.registry.Load().drivers[key.runtimeID]
	caps := activityCapabilities(driver)
	if !caps[capri.TaskList] && !caps[capri.SubagentList] && !caps[capri.TaskProbe] {
		return capri.Activity{}, unsupported
	}
	value, loaded := m.activityReads.LoadOrStore(key, &activityRead{done: make(chan struct{})})
	read := value.(*activityRead)
	if !loaded {
		// Canceling one HTTP waiter must not cancel other tabs' reads.
		go func() {
			defer close(read.done)
			defer m.activityReads.Delete(key)
			read.result = readActivity(driver, caps, key.source)
			if after, err := m.activityTarget(req, true); err != nil || after != key {
				read.err = protocol.ErrConflict
			}
		}()
	}
	select {
	case <-ctx.Done():
		return capri.Activity{}, ctx.Err()
	case <-read.done:
		return read.result, read.err
	}
}

// Keep each source independently bounded, including file scans that cannot
// interrupt a blocking syscall. Never echo native errors or task output.
func activitySource[T any](enabled bool, timeout time.Duration, read func(context.Context) (protocol.ActivityRows[T], error)) capri.ActivitySource[T] {
	result := capri.ActivitySource[T]{State: capri.ActivityUnsupported, Items: []T{}, At: time.Now().UnixMilli()}
	if !enabled {
		return result
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var rows protocol.ActivityRows[T]
	var err error
	done := make(chan struct{})
	go func() { rows, err = read(ctx); close(done) }()
	select {
	case <-done:
		switch {
		case errors.Is(err, protocol.ErrUnsupported):
		case errors.Is(err, context.DeadlineExceeded):
			result.State, result.Reason = capri.ActivityFailed, "timeout"
		case err != nil:
			result.State, result.Reason = capri.ActivityFailed, "unavailable"
		default:
			result.State, result.Complete = capri.ActivityOK, !rows.Partial
			result.Items = append(result.Items, rows.Items...)
		}
	case <-ctx.Done():
		result.State, result.Reason = capri.ActivityFailed, "timeout"
	}
	result.At = time.Now().UnixMilli()
	return result
}

func readActivity(d protocol.Driver, caps map[string]bool, source protocol.HistorySource) capri.Activity {
	out := capri.Activity{SessionID: source.ID, RuntimeID: d.Info().ID}
	var wg sync.WaitGroup
	wg.Go(func() {
		out.Tasks = activitySource(caps[capri.TaskList], 4*time.Second, func(ctx context.Context) (protocol.ActivityRows[capri.ActivityTask], error) {
			return d.(protocol.TaskRegistry).ActivityTasks(ctx, source)
		})
	})
	wg.Go(func() {
		out.Subagents = activitySource(caps[capri.SubagentList], 4*time.Second, func(ctx context.Context) (protocol.ActivityRows[capri.ActivitySubagent], error) {
			return d.(protocol.SubagentRegistry).ActivitySubagents(ctx, source)
		})
	})
	wg.Go(func() {
		out.Probe = activitySource(caps[capri.TaskProbe], 6*time.Second, func(ctx context.Context) (protocol.ActivityRows[capri.ActivityProcess], error) {
			return d.(protocol.TaskProber).ActivityProbe(ctx, source)
		})
	})
	wg.Wait()
	owned := map[string]bool{}
	tasks := out.Tasks.Items[:0]
	for _, t := range out.Tasks.Items {
		if t.TaskID == "" || t.SessionID != "" && t.SessionID != source.ID {
			out.Tasks.Complete = false
			continue
		}
		t.SessionID = source.ID
		owned[t.TaskID] = true
		tasks = append(tasks, t)
	}
	out.Tasks.Items = tasks
	agents := out.Subagents.Items[:0]
	for _, a := range out.Subagents.Items {
		if a.SubagentID == "" || a.ParentSessionID != "" && a.ParentSessionID != source.ID || a.ChildSessionID == source.ID {
			out.Subagents.Complete = false
			continue
		}
		a.ParentSessionID = source.ID
		agents = append(agents, a)
	}
	out.Subagents.Items = agents
	seen := map[string]bool{}
	processes := out.Probe.Items[:0]
	for _, p := range out.Probe.Items {
		if p.TaskID == "" {
			out.Probe.Complete = false
			continue
		}
		if !seen[p.TaskID] {
			seen[p.TaskID] = true
			processes = append(processes, p)
		}
	}
	out.Probe.Items = processes
	if out.Probe.Complete && out.Tasks.Complete {
		detached := []capri.ActivityProcess{}
		for _, p := range out.Probe.Items {
			if !owned[p.TaskID] {
				detached = append(detached, p)
			}
		}
		out.Detached = &detached
	}
	return out
}

func (m *Manager) ActivityAction(ctx context.Context, req capri.ActivityRequest, action string) (any, error) {
	if (action == capri.TaskOutput || action == capri.TaskKill) && req.TaskID == "" ||
		action == capri.SubagentCancel && req.SubagentID == "" || action == capri.TerminalBackground && req.TerminalID == "" {
		return nil, protocol.ErrInvalid
	}
	if action == capri.SubagentMessage && (req.AgentAddress == "" || len(req.Content) == 0) {
		return nil, protocol.ErrInvalid
	}
	key, err := m.activityTarget(req, action == capri.TaskOutput)
	if err != nil {
		return nil, err
	}
	driver := m.registry.Load().drivers[key.runtimeID]
	if !activityCapabilities(driver)[action] {
		return nil, unsupported
	}
	switch action {
	case capri.TaskOutput:
		log, err := driver.(protocol.TaskLogger).ActivityLog(ctx, key.source, req.TaskID)
		if err != nil {
			return nil, err
		}
		if log == nil || log.TaskID != req.TaskID {
			return nil, missing
		}
		return log, nil
	case capri.TaskKill:
		result, err := driver.(protocol.TaskKiller).KillActivityTask(ctx, key.source, req.TaskID, req.Source)
		if err != nil {
			return nil, err
		}
		if !result.ValidFor(req.TaskID) {
			return nil, protocol.ErrConflict
		}
		return result, nil
	case capri.SubagentCancel:
		return driver.(protocol.SubagentCanceller).CancelActivitySubagent(ctx, key.source, req.SubagentID)
	case capri.SubagentMessage:
		return driver.(protocol.SubagentMessenger).MessageActivitySubagent(ctx, key.source, req.SubagentMessagePayload)
	case capri.TerminalBackground:
		return driver.(protocol.TerminalBackgrounder).BackgroundTerminal(ctx, key.source, req.TerminalID)
	}
	return nil, unsupported
}

// Background work may outlive a prompt. Use the attachment generation and
// publish on the existing task carriers, even between turns.
func (current *session) activityEvent(event protocol.Event) {
	// Use the public activity rows for both the live update and its replay.
	// Native drivers that own their history retain their own format.
	var payload any
	switch event.Type {
	case protocol.TaskBackgrounded, protocol.TaskCompleted:
		task := event.Task
		if task == nil || task.TaskID == "" || task.SessionID != "" && task.SessionID != current.record.ID {
			return
		}
		row := *task
		row.SessionID = current.record.ID
		row.Running = event.Type == protocol.TaskBackgrounded
		payload = row
	case protocol.SubagentSpawned, protocol.SubagentProgress, protocol.SubagentFinished:
		agent := event.Subagent
		if agent == nil || agent.SubagentID == "" || agent.ParentSessionID != "" && agent.ParentSessionID != current.record.ID || agent.ChildSessionID == current.record.ID {
			return
		}
		row := *agent
		row.ParentSessionID = current.record.ID
		payload = row
	default:
		return
	}
	raw, err := json.Marshal(payload)
	var update map[string]any
	if err != nil || json.Unmarshal(raw, &update) != nil {
		return
	}
	update["sessionUpdate"] = string(event.Type)
	if event.Type == protocol.SubagentFinished {
		update["status"] = event.SubagentStatus
	}
	if (event.Type == protocol.SubagentFinished || event.Type == protocol.TaskCompleted) && event.Text != "" {
		update["output"] = event.Text
	}
	current.flush()
	current.appendUpdate(update, time.Now().UnixMilli())
	current.publish(capri.Event{"type": string(event.Type), "update": update})
}
