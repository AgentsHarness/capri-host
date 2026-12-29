package runtime

import (
	"context"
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
			if n, ok := owner.store.(protocol.SessionDoneNotifier); ok {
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
			var censusOwner *session
			var censusTokenValue censusToken
			if current, ok := m.lookup(key.source.ID); ok && current.taskRegistry != nil {
				current.mu.Lock()
				if !current.closed {
					censusOwner = current
					censusTokenValue = current.beginCensusTokenLocked()
				}
				current.mu.Unlock()
			}
			read.result = readActivity(driver, caps, key.source)
			if after, err := m.activityTarget(req, true); err != nil || after != key {
				read.err = protocol.ErrConflict
			} else if censusOwner != nil && read.result.Tasks.State == capri.ActivityOK {
				censusOwner.applyCensusSnapshot(censusTokenValue, read.result.Tasks.Items, read.result.Tasks.Complete)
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
	tasks, cleanComplete := cleanTaskRows(out.Tasks.Items, source.ID)
	if !cleanComplete {
		out.Tasks.Complete = false
	}
	owned := make(map[string]bool, len(tasks))
	for _, t := range tasks {
		owned[t.TaskID] = true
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

func cleanTaskRows(items []capri.ActivityTask, sessionID string) ([]capri.ActivityTask, bool) {
	tasks := items[:0]
	complete := true
	for _, t := range items {
		if t.TaskID == "" || t.SessionID != "" && t.SessionID != sessionID {
			complete = false
			continue
		}
		t.SessionID = sessionID
		tasks = append(tasks, t)
	}
	return tasks, complete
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
		if current, ok := m.lookup(key.source.ID); ok {
			current.scheduleCensusSync()
		}
		return result, nil
	case capri.SubagentCancel:
		return driver.(protocol.SubagentCanceller).CancelActivitySubagent(ctx, key.source, req.SubagentID)
	case capri.SubagentMessage:
		return driver.(protocol.SubagentMessenger).MessageActivitySubagent(ctx, key.source, req.SubagentMessagePayload)
	case capri.TerminalBackground:
		result, err := driver.(protocol.TerminalBackgrounder).BackgroundTerminal(ctx, key.source, req.TerminalID)
		if err == nil {
			if current, ok := m.lookup(key.source.ID); ok {
				current.scheduleCensusSync()
			}
		}
		return result, err
	}
	return nil, unsupported
}

// Background work may outlive a prompt. Use the attachment generation and
// publish on the existing task carriers, even between turns.
func (current *session) activityEvent(event protocol.Event) {
	update := protocol.ActivityUpdate(current.record.ID, event)
	if update == nil {
		return
	}
	current.censusEventLocked(event)
	if child := event.Subagent; child != nil {
		if event.Type == protocol.SubagentFinished {
			delete(current.runningChildren, child.SubagentID)
		} else {
			if current.runningChildren == nil {
				current.runningChildren = make(map[string]bool)
			}
			current.runningChildren[child.SubagentID] = true
		}
		current.progressLocked()
	}
	current.flush()
	current.appendUpdate(update, time.Now().UnixMilli())
	current.publish(capri.Event{"type": string(event.Type), "update": update})
}
