package runtime

import (
	"context"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// taskCensus tracks live background tasks for runtimes without a session
// store (Codex, OpenCode, AGY, DSH). Grok keeps its native store census.
// All fields are guarded by session.mu; the zero value is ready to use.
type taskCensus struct {
	running    map[string]struct{}
	seen       map[string]struct{}
	hasTasks   bool
	countKnown bool
	revision   uint64
	ticket     uint64
	applied    uint64
	published  censusView
}

type censusView struct {
	running  int
	count    int
	hasCount bool
	hasTasks bool
}

type censusToken struct {
	generation uint64
	peer       protocol.Peer
	revision   uint64
	ticket     uint64
}

func (c *taskCensus) view() censusView {
	return censusView{
		running:  len(c.running),
		count:    len(c.seen),
		hasCount: c.countKnown,
		hasTasks: c.hasTasks,
	}
}

func (c *taskCensus) addSeen(id string) {
	c.hasTasks = true
	// Live-only registries do not need to retain every finished process ID.
	if !c.countKnown {
		return
	}
	if c.seen == nil {
		c.seen = make(map[string]struct{})
	}
	c.seen[id] = struct{}{}
}

func (c *taskCensus) addRunning(id string) {
	if c.running == nil {
		c.running = make(map[string]struct{})
	}
	c.running[id] = struct{}{}
}

// writeTo projects one session row patch. bgRunning is always present so
// the last task finishing explicitly clears badges; bgCount is omitted until
// a complete native snapshot proves the historical total.
func (view censusView) writeTo(row map[string]any) {
	row["bgRunning"], row["hasTasks"] = view.running, view.hasTasks
	if view.hasCount {
		row["bgCount"] = view.count
	}
}

// publishCensusLocked emits a row-level global patch (no top-level sessionId)
// so it reaches clients even when they are viewing another session. Called
// with current.mu held.
func (current *session) publishCensusLocked() {
	view := current.census.view()
	if view.running != current.census.published.running {
		current.progressLocked()
	}
	if view == current.census.published {
		return
	}
	current.census.published = view
	if current.record.ID == "" {
		return
	}
	row := map[string]any{"sessionId": current.record.ID, "runtimeId": current.record.Runtime}
	view.writeTo(row)
	current.manager.bus.Publish(capri.Event{
		"type":   "sessions_changed",
		"params": map[string]any{"upserted": []any{row}},
	})
}

// censusEventLocked applies TaskBackgrounded/TaskCompleted idempotently.
// Turn completion never clears running tasks. Called with current.mu held.
func (current *session) censusEventLocked(event protocol.Event) {
	task := event.Task
	if current.taskRegistry == nil || task == nil {
		return
	}
	switch event.Type {
	case protocol.TaskBackgrounded:
		current.census.addSeen(task.TaskID)
		current.census.addRunning(task.TaskID)
	case protocol.TaskCompleted:
		delete(current.census.running, task.TaskID)
	default:
		return
	}
	// Bump even for duplicates so an in-flight snapshot taken before this
	// observation cannot overwrite newer event state.
	current.census.revision++
	current.publishCensusLocked()
}

// resetCensusConnectionLocked drops connection-owned live running state when
// a peer detaches or is replaced. History stays; reopening recalibrates.
func (current *session) resetCensusConnectionLocked() {
	current.census.revision++
	if len(current.census.running) == 0 {
		return
	}
	current.census.running = nil
	current.publishCensusLocked()
}

func (current *session) beginCensusTokenLocked() censusToken {
	current.census.ticket++
	return censusToken{
		generation: current.generation, peer: current.peer,
		revision: current.census.revision, ticket: current.census.ticket,
	}
}

// applyCensusSnapshot consumes session-validated native task rows. Complete
// snapshots may prove absence; partial snapshots only add or settle rows
// they actually observed. Tokens guard against concurrent events, newer
// snapshots, detach/reattach and closed sessions.
func (current *session) applyCensusSnapshot(token censusToken, items []capri.ActivityTask, complete bool) {
	current.mu.Lock()
	defer current.mu.Unlock()
	if current.closed || current.generation != token.generation || current.peer != token.peer ||
		current.census.revision != token.revision || token.ticket <= current.census.applied {
		return
	}
	// Only events advance revision. A successful older read must still
	// allow a concurrent newer snapshot to supersede it.
	current.census.applied = token.ticket

	if complete {
		clear(current.census.running)
		if reporter, ok := current.driver.(protocol.TaskHistoryReporter); ok && reporter.ReportsHistoricalTasks() {
			clear(current.census.seen)
			current.census.hasTasks = false
			current.census.countKnown = true
		}
	}
	for _, item := range items {
		current.census.addSeen(item.TaskID)
		if item.Running {
			current.census.addRunning(item.TaskID)
		} else {
			delete(current.census.running, item.TaskID)
		}
	}
	current.publishCensusLocked()
}

// calibrateCensus reads native tasks once without blocking callers. Timeout
// or failure keeps the last known state untouched.
func (current *session) calibrateCensus() {
	registry := current.taskRegistry
	if registry == nil {
		return
	}
	current.mu.Lock()
	if current.closed || current.peer == nil {
		current.mu.Unlock()
		return
	}
	source := current.record.source(0)
	token := current.beginCensusTokenLocked()
	current.mu.Unlock()

	sourceResult := activitySource(true, 4*time.Second, func(ctx context.Context) (protocol.ActivityRows[capri.ActivityTask], error) {
		return registry.ActivityTasks(ctx, source)
	})
	if sourceResult.State != capri.ActivityOK {
		return
	}
	items, clean := cleanTaskRows(sourceResult.Items, source.ID)
	current.applyCensusSnapshot(token, items, sourceResult.Complete && clean)
}

func (current *session) scheduleCensusSync() {
	if current.taskRegistry == nil {
		return
	}
	go current.calibrateCensus()
}
