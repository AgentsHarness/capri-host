package runtime

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/AgentsHarness/capri-host/internal/genrate"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type session struct {
	op              operationLock
	mu              sync.Mutex
	manager         *Manager
	driver          protocol.Driver
	kind            string // immutable owner for registry filtering, even during record replacement
	record          Record
	indexPending    bool // validated native child whose first index write failed
	nativeHistory   protocol.NativeHistory
	preview         string
	archiveRevision uint64
	archiveRead     chan struct{}
	archiveData     *archiveSnapshot
	verifiedReplica os.FileInfo
	archiveUpdated  int64
	archiveStale    bool
	liveBase        int64
	liveUpdates     bytes.Buffer
	liveIndex       replayIndex
	peer            protocol.Peer
	detach          chan struct{}
	generation      uint64
	closed          bool
	lastUse         time.Time
	active          *protocol.Prompt
	stall           stallWatch
	runningChildren map[string]bool
	lastTurnAt      int64
	lastTurnFailed  bool
	lastPromptID    string
	predictionTurn  string
	lastAction      string
	lastActionAt    int64
	started         int64
	compactAt       time.Time
	manual          *manualCompact
	queue           []queueEntry
	queueRevision   uint64
	settledIDs      []string
	drainedInputs   []protocol.Prompt
	clearing        bool
	settling        bool
	cancelSettled   bool
	hosted          bool
	switching       bool
	seen            map[string]bool
	pending         map[string]dialog
	dialogIDs       map[string]bool
	replying        int
	stream          strings.Builder
	streamType      protocol.Kind
	streamThought   protocol.ThoughtSpan
	streamAt        int64
	genRate         *genrate.Segment
	firstToken      bool
	usageSeq        uint64 // per session, reset with the Host process
	statsMu         sync.Mutex
	cached          *metricsCache
	taskRegistry    protocol.TaskRegistry
	census          taskCensus
}

func (manager *Manager) newSession(record Record) *session {
	return manager.sessionFor(manager.registry.Load(), record)
}

func (manager *Manager) sessionFor(registry *driverRegistry, record Record) *session {
	driver := registry.all[record.Runtime]
	native, _ := driver.(protocol.NativeHistory)
	current := &session{manager: manager, driver: driver, kind: record.Runtime, taskRegistry: registry.taskRegistries[record.Runtime], record: record, nativeHistory: native,
		op: make(operationLock, 1), hosted: registry.hostQueues[record.Runtime]}
	if _, ok := driver.(protocol.SessionArchive); ok && !record.NativeReplay {
		_, err := os.Lstat(current.path(".jsonl"))
		if errors.Is(err, os.ErrNotExist) {
			current.record.NativeReplay = true
			current.record.Persisted = record.Persisted || record.Updated != record.Created
		}
	}
	return current
}

func (current *session) busyLocked() bool {
	return current.active != nil || !current.compactAt.IsZero()
}

func (current *session) stateLocked() capri.SessionState {
	record := current.record
	return capri.SessionState{SessionID: record.ID, RuntimeID: record.Runtime, Cwd: record.Cwd, Title: cmp.Or(record.Title, current.preview),
		LastTurnAt: current.lastTurnAt, LastTurnFailed: current.lastTurnFailed, LastPromptID: current.lastPromptID, LastAction: current.lastAction,
		StallID: current.stall.id, RuntimeMode: current.restoredModeLocked(),
		Context: record.Context, CurrentModelID: record.Model, ReasoningEffort: record.Effort,
		CreatedAt: record.Created, LastActiveAt: max(record.Updated, current.lastActionAt), UpdatedAt: time.UnixMilli(record.Updated).UTC().Format(time.RFC3339Nano),
		Compacting: current.manual != nil && !current.compactAt.IsZero(), Busy: current.busyLocked(), AwaitingInput: len(current.pending) > 0}
}

func (current *session) snapshot() (capri.SessionState, []capri.PendingReq, bool) {
	current.mu.Lock()
	defer current.mu.Unlock()
	var pending []capri.PendingReq
	for _, item := range current.pending {
		pending = append(pending, item.wire)
	}
	return current.stateLocked(), pending, current.peer != nil
}

type openIntent struct {
	agentPreset    string
	selectingModel bool
}

func (current *session) open(ctx context.Context) error {
	return current.openWith(ctx, openIntent{})
}

func (current *session) openWith(ctx context.Context, intent openIntent) error {
	if err := current.refreshIdleHistory(); err != nil {
		return err
	}
	current.mu.Lock()
	if current.closed {
		current.mu.Unlock()
		return missing
	}
	if current.peer != nil {
		current.mu.Unlock()
		return nil
	}
	// Most discovered sessions never open. Initialize live state before
	// Open can deliver callbacks, preserving prompt IDs across reopens.
	if current.seen == nil {
		current.seen = make(map[string]bool)
		current.pending = make(map[string]dialog)
		current.genRate = genrate.New()
	}
	current.generation++
	current.predictionTurn = ""
	current.dialogIDs = nil
	current.replying = 0
	generation := current.generation
	record := current.record
	current.mu.Unlock()
	driver := current.driver
	if !driver.Info().Available {
		return protocol.ErrUnsupported
	}
	deadline, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	sink := protocol.Sink{
		Emit: func(event protocol.Event) { current.receive(generation, event) },
		Ask: func(req protocol.Interaction, reply func(protocol.Answer) error) {
			current.request(generation, req, reply)
		},
		WithdrawInteraction: func(nativeID string) { current.withdrawInteraction(generation, nativeID) },
	}
	options := record.options()
	options.SelectingModel = intent.selectingModel
	if intent.agentPreset != "" {
		options.AgentPreset = intent.agentPreset
	}
	current.manager.residents.Store(current, record.ID)
	peer, result, err := driver.Open(deadline, options, sink)
	// A new Codex thread lives only in app-server until its first write.
	// Recreate a lost draft only on that specific rejection, never on a
	// generic read failure or for a session with native or local history.
	replacingDraft := false
	if errors.Is(err, protocol.ErrNoRollout) && peer == nil && record.NativeID != "" &&
		!record.Persisted && record.File == "" && record.Title == "" && record.Updated == record.Created {
		if _, statErr := os.Lstat(current.path(".jsonl")); errors.Is(statErr, os.ErrNotExist) {
			replacingDraft = true
			options.NativeID = ""
			peer, result, err = driver.Open(deadline, options, sink)
		}
	}
	if err == nil && peer == nil {
		err = errors.New("运行时未返回会话连接")
	}
	if err == nil && options.NativeID != "" && result.NativeID != "" && options.NativeID != result.NativeID {
		err = protocol.ErrConflict
	}
	// Pi keeps names only in memory until it writes the first message.
	if err == nil && current.manager.registry.Load().archives[record.Runtime] == nil && !record.Persisted && record.Title != "" {
		if renamer, ok := driver.(protocol.NativeRenamer); ok {
			_, err = renamer.Rename(deadline, peer, record.Title)
		}
	}
	current.mu.Lock()
	if err == nil && replacingDraft {
		if result.NativeID == "" {
			err = protocol.ErrConflict
		} else {
			current.record.NativeID = result.NativeID
			if err = current.saveLocked(); err != nil {
				current.record.NativeID = record.NativeID
			}
		}
	}
	if err != nil {
		current.manager.residents.Delete(current)
		current.generation++
		current.resetCensusConnectionLocked()
		current.clearPending()
		current.mu.Unlock()
		if peer != nil {
			peer.Close()
		}
		return err
	}
	current.peer = peer
	detach := make(chan struct{})
	current.detach = detach
	oldModel, oldEffort := current.record.Model, current.record.Effort
	current.record.attach(result)
	if record.NativeID != "" && (oldModel != current.record.Model || oldEffort != current.record.Effort) {
		current.publish(capri.Event{"type": "models_update", "params": map[string]any{"currentModelId": current.record.Model, "reasoningEffort": current.record.Effort}})
	}
	current.refreshNativeSize()
	// Brand-new native conversations cannot have pre-existing background
	// tasks; only resumed/reattached ones need silent snapshot calibration.
	needsCensusSync := record.NativeID != ""
	current.mu.Unlock()
	if needsCensusSync {
		current.scheduleCensusSync()
	}
	go func() {
		select {
		case <-detach:
			return
		case <-peer.Done():
		}
		current.mu.Lock()
		defer current.mu.Unlock()
		if generation != current.generation {
			return
		}
		current.detachLocked("Agent 进程已退出")
	}()
	return nil
}

func (current *session) stop() {
	current.mu.Lock()
	peer := current.detachLocked("Agent 进程已停止")
	current.mu.Unlock()
	if peer != nil {
		peer.Close()
	}
}

func (current *session) detachLocked(reason string) protocol.Peer {
	current.manager.residents.Delete(current)
	current.generation++
	current.resetCensusConnectionLocked()
	current.runningChildren = nil
	peer := current.peer
	current.peer = nil
	if current.detach != nil {
		close(current.detach)
		current.detach = nil
	}
	current.interruptCompactionLocked(reason)
	current.finish(protocol.Event{Type: protocol.Failed, Text: reason})
	current.endReplay()
	current.clearPending()
	return peer
}

func (current *session) changed() {
	current.manager.bus.Publish(capri.Event{"type": "sessions_changed"})
}

func (current *session) publish(event capri.Event) {
	event["sessionId"] = current.record.ID
	event["runtimeId"] = current.record.Runtime
	event["agentTimestampMs"] = time.Now().UnixMilli()
	current.manager.bus.Publish(event)
}

func promptText(prompt protocol.Prompt) string {
	if len(prompt.Blocks) == 1 {
		text, _ := prompt.Blocks[0]["text"].(string)
		return text
	}
	var parts []string
	for _, block := range prompt.Blocks {
		if text, _ := block["text"].(string); text != "" {
			parts = append(parts, text)
		}
	}
	return strings.Join(parts, "\n")
}

func promptSummary(prompt protocol.Prompt) string {
	if text := strings.Join(strings.Fields(promptText(prompt)), " "); text != "" {
		return protocol.PromptPreview(text, 240)
	}
	for _, block := range prompt.Blocks {
		if block["type"] == "image" {
			return "[图片]"
		}
	}
	return ""
}

func (current *session) queueChanged() {
	if !current.hosted && len(current.queue) > 0 {
		// The native queue owns the next input until it reports delivery.
		current.setStallLocked("")
	}
	current.queueRevision++
	current.publish(capri.Event{"type": "queue_changed", "params": current.queueState()})
}

func (current *session) begin(prompt protocol.Prompt) {
	current.predictionTurn = ""
	current.lastAction, current.lastActionAt = "user_message_chunk", time.Now().UnixMilli()
	current.beginReplay()
	if current.record.NativeReplay {
		current.record.Persisted = true
	}
	current.active = &prompt
	current.firstToken = false
	current.started = time.Now().UnixMilli()
	current.record.Updated = current.started
	if current.record.Title == "" && current.preview == "" {
		current.preview = cmp.Or(protocol.PromptPreview(promptText(prompt), 70), "图片")
		if current.nativeHistory == nil {
			current.record.Title = current.preview
		}
	}
	if err := current.saveLocked(); err != nil {
		log.Printf("保存会话失败 %v", err)
	}
	// A hosted drain transfers the prompt ID before busy. Otherwise the FE
	// mistakes the new busy state for the previous turn and defers adoption.
	if current.hosted {
		current.queueChanged()
	}
	current.publish(capri.Event{"type": "busy"})
	if !current.hosted {
		current.queueChanged()
	}
	current.publishInput(prompt, current.started)
	current.changed()
}

func (current *session) publishInput(prompt protocol.Prompt, stamp int64) {
	current.progressLocked()
	current.resetGenRate()
	steer := prompt.Behavior == capri.Steer
	// The interjection ID identifies the whole message. Keep the original
	// block boundaries in history, but publish one live text event per ID.
	if steer {
		if text := promptText(prompt); text != "" {
			current.publish(capri.Event{"type": "session_interjection", "params": map[string]any{
				"sessionId": current.record.ID, "interjectionId": prompt.ID, "text": text,
			}})
		}
	}
	for _, block := range prompt.Blocks {
		update := map[string]any{"sessionUpdate": "user_message_chunk", "content": map[string]any(block)}
		if steer {
			update["_meta"] = map[string]any{"isInterjection": true}
		}
		current.appendUpdate(update, stamp)
		if block["type"] == "image" {
			current.publish(capri.Event{"type": "image", "role": "user", "data": block["data"], "mimeType": block["mimeType"]})
		} else if text, _ := block["text"].(string); !steer && text != "" {
			meta, _ := block["_meta"].(map[string]any)
			_, shell := meta["bash_command"].(string)
			current.publish(capri.Event{"type": "user_chunk", "text": text, "streamStartMs": current.started, "isShell": shell, "promptId": prompt.ID, "meta": map[string]any{"promptId": prompt.ID}})
		}
	}
}

func (current *session) finish(event protocol.Event) {
	if current.active == nil {
		return
	}
	current.completeTurn(event)
	current.settling, current.cancelSettled = false, false
	if !current.hosted {
		current.queue = nil
	} else {
		current.queue = slices.Delete(current.queue, 0, current.submittedCount())
	}
	current.touchIdleLocked()
	current.queueChanged()
	if err := current.saveLocked(); err != nil {
		log.Printf("保存会话失败 %v", err)
	}
	current.changed()
}

// A follow-up closes the previous turn without discarding the remaining queue.
func (current *session) completeTurn(event protocol.Event) {
	defer current.endWatchLocked()
	reason, message := terminalResult(event)
	current.flush()
	current.resetGenRate()
	current.clearPending()
	now := time.Now()
	current.record.Updated = now.UnixMilli()
	current.refreshNativeSize()
	id := current.active.ID
	current.lastTurnAt, current.lastTurnFailed, current.lastPromptID = now.UnixMilli(), reason == "error", id
	current.markSettled(id)
	meta := map[string]any{"promptId": id, "agentTimestampMs": now.UnixMilli()}
	update := map[string]any{"sessionUpdate": "turn_completed", "prompt_id": id, "stop_reason": reason, "elapsed_ms": now.UnixMilli() - current.started}
	if message != "" {
		update["agent_result"] = message
		failure := event.LiveError()
		failure["promptId"] = id
		failure["meta"] = meta
		current.publish(failure)
	}
	current.appendUpdate(update, now.UnixMilli())
	summary := promptSummary(*current.active)
	completed := capri.TurnCompletedEventPayload{PromptID: id, PromptText: summary, Update: update, Meta: meta, StopReason: reason}
	if event.Type == protocol.Done && event.PredictionTurnID != "" {
		current.predictionTurn = event.PredictionTurnID
		completed.PredictionTurnID = event.PredictionTurnID
	}
	current.publish(completed.Event())
	current.publish(capri.DoneEventPayload{PromptID: id, PromptText: summary, StopReason: reason, Meta: meta}.Event())
	current.active = nil
	current.drainedInputs = nil
	current.endReplay()
}

func (current *session) resetGenRate() {
	if current.genRate != nil && current.genRate.Reset() {
		current.publish(capri.Event{"type": "gen_rate", "active": false})
	}
}

func (current *session) observeGenRate(event protocol.Event, now int64) {
	if event.Text == "" || current.genRate == nil {
		return
	}
	ts := now
	agentClock := false
	if event.TimestampMs > 0 {
		ts = event.TimestampMs
		agentClock = true
	} else if event.StreamStartMs > 0 {
		agentClock = true
	}
	if rate, ok := current.genRate.Observe(event.Text, ts, agentClock, event.StreamStartMs); ok {
		current.publish(capri.Event{"type": "gen_rate", "active": true, "rate": rate})
	}
}

func (current *session) usageLocked(event protocol.Event) {
	current.flush()
	update := map[string]any{"sessionUpdate": "usage_update"}
	if event.Context != nil {
		window := *event.Context
		if window.Size == 0 && current.record.Context != nil {
			window.Size = current.record.Context.Size
		}
		current.record.Context = &window
		update["used"], update["size"] = window.Used, window.Size
	}
	if event.Usage != nil {
		current.usageSeq++
		update["usage"], update["modelId"] = event.Usage, cmp.Or(event.Model, current.record.Model)
	}
	current.appendUpdate(update, time.Now().UnixMilli())
	live := capri.UsageEvent(current.record.Context)
	if event.Usage != nil {
		live["usage"] = event.Usage
		live["usageSeq"] = current.usageSeq
		live["modelId"] = update["modelId"]
	}
	current.publish(live)
}

func (current *session) receive(generation uint64, event protocol.Event) {
	current.mu.Lock()
	defer current.mu.Unlock()
	if generation != current.generation {
		return
	}
	if event.Type != protocol.SteerCancelled && event.TurnID != "" && (current.active == nil || event.TurnID != current.active.ID) {
		return
	}
	switch event.Type {
	case protocol.Prediction:
		if current.active == nil && !current.closed && event.PredictionTurnID != "" &&
			event.PredictionTurnID == current.predictionTurn && event.Text != "" {
			current.publish(capri.Event{"type": "follow_ups", "params": map[string]any{
				"sourceTurnId": event.PredictionTurnID, "prediction": event.Text,
			}})
		}
		return
	case protocol.RetryStatus:
		if current.active != nil {
			current.publish(capri.Event{"type": "status", "text": "", "retrying": event.Retrying})
		}
		return
	case protocol.NativeInput:
		// A native queue may start an idle turn, or deliver several messages
		// in one step. An explicit Host start already owns its initial input.
		prompt := event.Submission
		if prompt == nil || prompt.ID == "" || current.closed || current.seen[prompt.ID] {
			return
		}
		if current.active == nil {
			initial := *prompt
			initial.Behavior = ""
			current.seen[prompt.ID] = true
			current.begin(initial)
		} else if prompt.Behavior == capri.Steer {
			current.seen[prompt.ID] = true
			current.publishInput(*prompt, time.Now().UnixMilli())
		}
		return
	case protocol.TaskBackgrounded, protocol.TaskCompleted, protocol.SubagentSpawned, protocol.SubagentProgress, protocol.SubagentFinished:
		current.activityEvent(event)
		return
	case protocol.MCPServerStatus, protocol.MCPServersUpdated:
		params := map[string]any{}
		if state := event.MCP; state != nil {
			params["name"], params["status"], params["detail"] = state.Name, state.Status, state.Detail
		}
		current.publish(capri.Event{"type": string(event.Type), "params": params})
		return
	case protocol.CommandsUpdated:
		cmds := event.Commands
		if cmds == nil {
			cmds = []protocol.Command{}
		}
		current.publish(capri.Event{"type": "commands_update", "commands": cmds})
		return
	case protocol.InboxUpdated:
		items := event.InboxItems
		if items == nil {
			items = []protocol.InboxItem{}
		}
		current.publish(capri.Event{"type": "inbox_changed", "items": items})
		return
	case protocol.SteerCancelled:
		current.settleSteer(event.TurnID)
		return
	}
	if event.Type == protocol.Notice {
		if event.Text != "" {
			current.publish(capri.Event{"type": "status", "text": event.Text, "notice": true})
		}
		return
	}
	if event.Compaction != nil {
		if current.manual != nil && !current.compactAt.IsZero() {
			if event.Type != protocol.CompactStarted && current.manual.end.Type == "" {
				current.manual.end = event
			}
			return
		}
		// Ignore late manual events and orphaned terminals after the RPC.
		if event.Compaction.Reason == "manual" {
			return
		}
		if event.Type == protocol.CompactStarted || current.active != nil || !current.compactAt.IsZero() {
			current.compactionLocked(event)
		}
		return
	}
	if event.Type == protocol.Model {
		if !current.switching {
			// Pi's native model and thinking controls append to the session file.
			// A catalog refresh must not mistake this for an external edit.
			current.refreshNativeSize()
			if event.Model != current.record.Model {
				current.record.Effort = ""
				current.record.Context = nil
			}
			current.record.Model = event.Model
			params := map[string]any{"currentModelId": event.Model}
			if event.Effort != nil {
				current.record.Effort = *event.Effort
				params["reasoningEffort"] = *event.Effort
			}
			current.publish(capri.Event{"type": "models_update", "params": params})
		}
		if event.API != "" {
			current.record.API = event.API
		}
		if event.Context != nil {
			window := *event.Context
			if current.record.Context != nil {
				window.Used = current.record.Context.Used
			}
			current.record.Context = &window
			current.publish(capri.UsageEvent(&window))
		}
		return
	}
	if event.Type == protocol.Modes {
		if event.Modes != nil {
			if event.Modes.Permission != "" {
				current.record.Permission = event.Modes.Permission
			}
			current.record.Plan = event.Modes.Plan
			if event.Modes.AgentPreset != "" {
				current.record.AgentPreset = event.Modes.AgentPreset
			}
			current.publish(capri.Event{"type": "modes_update", "modes": *event.Modes})
		}
		return
	}
	if current.active == nil {
		return
	}
	switch event.Type {
	case protocol.Usage:
		current.usageLocked(event)
	case protocol.Text, protocol.Thought:
		if event.Text != "" || event.Thought.EndMs > 0 {
			current.progressLocked()
		}
		current.lastAction, current.lastActionAt = string(event.Type), time.Now().UnixMilli()
		if !current.firstToken && event.Text != "" {
			current.firstToken = true
			current.record.FirstTokenMs += max(0, time.Now().UnixMilli()-current.started)
			current.record.TimedTurns++
		}
		if current.streamType != event.Type || current.streamThought.ID != event.Thought.ID {
			current.flush()
		}
		if current.stream.Len() == 0 {
			current.streamAt = time.Now().UnixMilli()
		}
		current.streamType = event.Type
		current.streamThought = event.Thought
		current.stream.WriteString(event.Text)
		var live capri.Event
		if event.Type == protocol.Thought {
			live = capri.ThoughtEvent(event.Text)
		} else {
			live = capri.ChunkEvent(event.Text)
		}
		live["streamStartMs"] = current.started
		event.Thought.Attach(live)
		current.publish(live)
		current.observeGenRate(event, current.lastActionAt)
		if event.Thought.EndMs > 0 {
			current.flush()
		}
	case protocol.StreamDelta:
		if event.Text != "" {
			current.progressLocked()
		}
		now := time.Now().UnixMilli()
		current.lastActionAt = now
		current.observeGenRate(event, now)
	case protocol.ToolCall, protocol.ToolUpdate:
		current.lastAction, current.lastActionAt = string(event.Type), time.Now().UnixMilli()
		current.flush()
		if event.Tool == nil {
			return
		}
		current.observeToolLocked(event)
		if event.Type == protocol.ToolCall {
			current.resetGenRate()
		}
		update := event.Tool.Update(event.Type)
		// Only explicitly transient snapshots are disposable; other drivers may stream deltas.
		snapshot := event.Type == protocol.ToolUpdate && event.Tool.Status == "in_progress" && update["transient"] == true
		if snapshot {
			delete(update, "transient")
		} else {
			current.appendUpdate(update, time.Now().UnixMilli())
		}
		if event.Type == protocol.ToolUpdate {
			current.publish(capri.ToolCallUpdateEvent(update))
		} else {
			current.publish(capri.ToolCallEvent(update))
		}
	case protocol.SteerDrained, protocol.FollowUpDrained:
		current.drain(event)
	case protocol.Dequeue:
		current.dequeue(event)
	case protocol.Failed, protocol.Cancelled, protocol.Done:
		if current.settling {
			return
		}
		if current.cancelSettled {
			event.Type = protocol.Cancelled
		}
		recovering := current.stall.recovery != nil && event.Type == protocol.Cancelled
		if recovering || current.hosted && len(current.queue) > 0 {
			// The stdout reader also delivers RPC replies; don't block it on op or Start.
			current.settling = true
			go current.advance(generation, current.active.ID, event)
			return
		}
		current.finish(event)
	}
}

func (current *session) Start(ctx context.Context, prompt protocol.Prompt) error {
	if err := current.op.LockContext(ctx); err != nil {
		return err
	}
	defer current.endOp()
	return current.startLocked(ctx, prompt)
}

func (current *session) startLocked(ctx context.Context, prompt protocol.Prompt) error {
	if prompt.ID == "" {
		prompt.ID = uniqueID("turn")
	}
	current.mu.Lock()
	duplicate := current.seen[prompt.ID]
	current.mu.Unlock()
	if duplicate {
		return nil
	}
	if err := current.open(ctx); err != nil {
		event := protocol.FailedTurn(prompt.ID, err).LiveError()
		current.mu.Lock()
		current.publish(event)
		current.mu.Unlock()
		return err
	}
	if err := current.lockReplay(ctx); err != nil {
		return err
	}
	peer := current.peer
	if peer == nil {
		current.publish(protocol.Event{Type: protocol.Failed, TurnID: prompt.ID, Text: "Agent 进程已退出"}.LiveError())
		current.mu.Unlock()
		return errors.New("进程已退出")
	}
	if prompt.Behavior != "" && prompt.Behavior != capri.Steer && prompt.Behavior != capri.FollowUp {
		current.mu.Unlock()
		return protocol.ErrInvalid
	}
	if current.active != nil || prompt.Behavior != "" {
		if current.stall.recovery != nil && (!current.hosted || prompt.Behavior == capri.Steer) {
			current.mu.Unlock()
			return protocol.ErrBusy
		}
		behavior := cmp.Or(prompt.Behavior, capri.FollowUp)
		if !current.queueCapabilities()[behavior] {
			current.mu.Unlock()
			return unsupported
		}
		if behavior == capri.Steer && (current.active == nil || current.settling) {
			current.mu.Unlock()
			return protocol.ErrBusy
		}
	}
	current.seen[prompt.ID] = true
	if current.active != nil {
		hosted := current.hosted
		if hosted {
			for _, block := range prompt.Blocks {
				meta, _ := block["_meta"].(map[string]any)
				if _, shell := meta["bash_command"]; shell {
					delete(current.seen, prompt.ID)
					current.publish(capri.Event{"type": "log", "text": "运行中不能排队执行命令"})
					current.mu.Unlock()
					return protocol.ErrBusy
				}
			}
		}
		if prompt.Behavior != capri.Steer {
			prompt.Behavior = capri.FollowUp
		}
		index := len(current.queue)
		if prompt.Behavior == capri.Steer {
			index = current.steerCount()
		}
		item := queueEntry{Prompt: prompt, version: 1}
		if hosted && prompt.Behavior == capri.FollowUp && !current.settling && index == current.submittedCount() {
			batch, ok := peer.(protocol.BatchQueue)
			item.batched = ok && batch.BatchFollowUps() && !strings.HasPrefix(promptText(prompt), "/")
		}
		current.queue = slices.Insert(current.queue, index, item)
		current.queueChanged()
		current.mu.Unlock()
		if hosted {
			if item.native() {
				return current.sendQueued(ctx, peer.(protocol.HostQueue), item, item, -1)
			}
			return nil
		}
	} else {
		// The previous turn may have settled while the client was sending.
		prompt.Behavior = ""
		current.begin(prompt)
		current.mu.Unlock()
	}
	return current.submit(ctx, peer, prompt)
}

func (current *session) submit(ctx context.Context, peer protocol.Peer, prompt protocol.Prompt) error {
	deadline, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := peer.Start(deadline, prompt); err != nil {
		current.mu.Lock()
		if errors.Is(err, protocol.ErrUnsupported) || errors.Is(err, protocol.ErrInvalid) {
			delete(current.seen, prompt.ID)
		}
		if current.active != nil && current.active.ID == prompt.ID {
			current.finish(protocol.FailedTurn(prompt.ID, err))
		} else {
			for index, next := range current.queue {
				if next.ID == prompt.ID {
					current.queue = slices.Delete(current.queue, index, index+1)
					current.queueChanged()
					current.publish(capri.Event{"type": "log", "text": fmt.Sprintf("追加消息失败 %v", err)})
					break
				}
			}
		}
		current.mu.Unlock()
		return err
	}
	return nil
}

// A managed turn owns its queue and op lock. An independent store lends the
// turn controller for exactly this ID, without transferring peer lifetime.
func (owner sessionOwner) turns(ctx context.Context) (protocol.Turns, error) {
	if owner.current != nil {
		return owner.current, nil
	}
	peer, err := owner.borrow(ctx)
	return peer, err
}

func (manager *Manager) PromptWithOpts(ctx context.Context, id string, blocks []capri.ContentBlock, opts capri.PromptOpts) (string, map[string]any, error) {
	owner, err := manager.resolve(id)
	if err != nil {
		return "", nil, err
	}
	return "", nil, manager.startPrompt(ctx, owner, blocks, opts)
}

func (manager *Manager) AdmitQueuedPrompt(ctx context.Context, req capri.PromptRequest) error {
	if req.SessionID == "" || len(req.Blocks) == 0 {
		return protocol.ErrInvalid
	}
	behavior, _ := req.Meta["streamingBehavior"].(string)
	if behavior != "" && behavior != capri.Steer && behavior != capri.FollowUp {
		return protocol.ErrInvalid
	}
	owner, err := manager.resolve(req.SessionID)
	if err != nil {
		return err
	}
	if err := owner.queueAccess(cmp.Or(behavior, capri.FollowUp)); err != nil {
		return err
	}
	// Settlement may race admission. The session's turn controller rechecks
	// the queue under its own mutation lock when it starts this prompt.
	return manager.startPrompt(ctx, owner, req.Blocks, req.PromptOpts)
}

func (manager *Manager) startPrompt(ctx context.Context, owner sessionOwner, blocks []capri.ContentBlock, opts capri.PromptOpts) error {
	pid, _ := opts.Meta["promptId"].(string)
	behavior, _ := opts.Meta["streamingBehavior"].(string)
	prompt := protocol.Prompt{ID: cmp.Or(pid, opts.MessageID), Blocks: blocks, Behavior: behavior, MessageID: opts.MessageID, Meta: opts.Meta}
	if value, exists := opts.Meta["questionTimeoutSecs"]; exists {
		seconds, ok := value.(float64)
		if !ok || seconds < 0 || seconds > 86400 || seconds != float64(int(seconds)) {
			return protocol.ErrInvalid
		}
		timeout := time.Duration(seconds) * time.Second
		prompt.QuestionTimeout = &timeout
		prompt.Meta = maps.Clone(opts.Meta)
		delete(prompt.Meta, "questionTimeoutSecs")
	}
	turns, err := owner.turns(ctx)
	if err == nil {
		err = turns.Start(ctx, prompt)
	}
	if err != nil && owner.store != nil {
		event := protocol.FailedTurn(prompt.ID, err).LiveError()
		event["sessionId"], event["runtimeId"] = owner.id, owner.driver.Info().ID
		manager.bus.Publish(event)
	}
	return err
}

func (manager *Manager) CancelWithMeta(id string, meta map[string]any) {
	owner, err := manager.resolve(id)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if turns, err := owner.turns(ctx); err == nil {
		cancelTurn(ctx, turns, meta)
	}
}

func cancelTurn(ctx context.Context, turns protocol.Turns, meta map[string]any) error {
	if controller, ok := turns.(protocol.CancelOptions); ok {
		return controller.CancelWithMeta(ctx, meta)
	}
	return turns.Cancel(ctx)
}

func (current *session) Cancel(ctx context.Context) error {
	return current.CancelWithMeta(ctx, nil)
}

func (current *session) CancelWithMeta(_ context.Context, meta map[string]any) error {
	current.mu.Lock()
	current.endWatchLocked()
	if current.settling {
		current.cancelSettled = true
		current.mu.Unlock()
		return nil
	}
	if current.manual != nil {
		current.manual.cancel()
		current.mu.Unlock()
		return nil
	}
	target := current.active
	if target != nil {
		current.cancelSettled = true
	}
	var cancelled []dialog
	for key, item := range current.pending {
		cancelled = append(cancelled, item)
		current.resolve(key, true, false)
		current.replying++
	}
	generation := current.generation
	current.mu.Unlock()
	for _, item := range cancelled {
		current.deliver(generation, item.reply, protocol.Answer{Cancelled: true})
	}
	current.op.Lock()
	defer current.endOp()
	current.mu.Lock()
	peer, active := current.peer, current.active
	current.mu.Unlock()
	if peer != nil && active != nil && active == target {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := cancelTurn(ctx, peer, meta); err != nil {
			current.stop()
			return err
		}
	}
	return nil
}

func (manager *Manager) QueueStatus(id string) map[string]any {
	owner, err := manager.resolve(id)
	if err != nil {
		return nil
	}
	if queue, ok := owner.records.(protocol.QueueStatusReader); ok {
		return queue.QueueStatus(id)
	}
	return nil
}

func (current *session) QueueStatus(_ string) map[string]any {
	current.mu.Lock()
	defer current.mu.Unlock()
	return current.queueState()
}
