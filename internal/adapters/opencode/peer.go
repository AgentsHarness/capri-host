package opencode

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type pendingToolMeta struct {
	name    string
	startMs int64
	input   object
	shellID string
}

type steerEntry struct {
	inboxID  string
	promptID string
	blocks   []capri.ContentBlock
}

type compactOutcome struct {
	text         string
	tokensBefore int64
	tokensAfter  int64
	err          error
}

type peer struct {
	driver   *Driver
	publicID string
	cwd      string
	id       string
	sink     protocol.Sink
	done     chan struct{}
	closed   bool

	mu          sync.Mutex
	model       string
	effort      string
	agent       string
	permission  string
	customRules []ocPermissionRule
	windows     map[string]int64
	commands    []string
	retrying    bool
	turnID           string
	stepStartMs      int64
	stepFirstTokenMs int64
	stepStreamedMs   int64
	stepModel        string
	thoughts        map[string]protocol.ThoughtSpan
	tools           map[string]*pendingToolMeta
	steers          []steerEntry
	ownPromptIDs    map[string]bool
	inbox           []ocInboxItem
	shellCancel     context.CancelFunc
	shellTurn   string
	compactCh       chan compactOutcome
	subagents       map[string]capri.ActivitySubagent
	bgTasks         map[string]capri.ActivityTask
	sessionCost     float64
	sessionTokens   ocTokens
	hasSessionUsage bool
}

func newPeer(d *Driver, publicID, cwd string, sess ocSessionInfo, sink protocol.Sink) *peer {
	model, effort := "", ""
	if sess.Model != nil {
		model = sess.Model.fullID()
		effort = sess.Model.Variant
	}
	agent := cmp.Or(sess.Agent, "build")
	hasUsage := sess.Cost > 0 || !sess.Tokens.zero()
	perm := inferPermission(sess.Permissions)
	var customRules []ocPermissionRule
	if perm == permCustom {
		customRules = slices.Clone(sess.Permissions)
	}
	return &peer{
		driver:          d,
		publicID:        publicID,
		cwd:             cwd,
		id:              sess.ID,
		sink:            sink,
		done:            make(chan struct{}),
		model:           model,
		effort:          effort,
		agent:           agent,
		permission:      perm,
		customRules:     customRules,
		thoughts:        make(map[string]protocol.ThoughtSpan),
		tools:           make(map[string]*pendingToolMeta),
		ownPromptIDs:    make(map[string]bool),
		subagents:       make(map[string]capri.ActivitySubagent),
		bgTasks:         make(map[string]capri.ActivityTask),
		sessionCost:     sess.Cost,
		sessionTokens:   sess.Tokens,
		hasSessionUsage: hasUsage,
	}
}

func (p *peer) Done() <-chan struct{} { return p.done }
func (p *peer) AgentPID() int         { return p.driver.cachedPID() }

func (p *peer) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	cancel := p.shellCancel
	p.shellCancel = nil
	close(p.done)
	p.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	p.driver.removePeer(p)
}

func promptParts(blocks []capri.ContentBlock) (text string, files []object) {
	var parts []string
	for _, block := range blocks {
		switch block["type"] {
		case "text":
			if t, ok := block["text"].(string); ok {
				parts = append(parts, t)
			}
		case "image":
			data, _ := block["data"].(string)
			mime, _ := block["mimeType"].(string)
			if data != "" && mime != "" {
				files = append(files, object{
					"uri":    "data:" + mime + ";base64," + data,
					"source": object{"type": "inline"},
				})
			}
		}
	}
	return strings.Join(parts, "\n"), files
}

func (p *peer) isKnownCommand(ctx context.Context, name string) bool {
	if name == "" {
		return false
	}
	p.mu.Lock()
	cached := p.commands
	p.mu.Unlock()
	if slices.Contains(cached, name) {
		return true
	}
	if cmds, err := p.Commands(ctx); err == nil {
		for _, c := range cmds {
			if c.Name == name {
				return true
			}
		}
	}
	return false
}

func (p *peer) Start(ctx context.Context, prompt protocol.Prompt) error {
	if cmd, isShell := prompt.ShellCommand(); isShell {
		if cmd == "" || prompt.Behavior != "" {
			return protocol.ErrInvalid
		}
		return p.startShell(ctx, prompt.ID, cmd)
	}
	if prompt.Behavior != "" {
		return protocol.ErrUnsupported
	}
	text, files := promptParts(prompt.Blocks)
	// Dispatch native slash commands through /command when they match.
	if strings.HasPrefix(text, "/") && len(prompt.Blocks) >= 1 {
		cmdLine := text[1:]
		name, args, _ := strings.Cut(cmdLine, " ")
		if name != "" && !strings.ContainsAny(name, "/\n\r\t") && p.isKnownCommand(ctx, name) {
			body := object{"name": name, "text": strings.TrimSpace(args)}
			if len(files) > 0 {
				body["files"] = files
			}
			p.mu.Lock()
			p.turnID = prompt.ID
			p.mu.Unlock()
			return mapAPIError(p.driver.doJSON(ctx, true, http.MethodPost, "/api/session/"+url.PathEscape(p.id)+"/command", body, nil))
		}
	}
	body := object{"text": text}
	msgID := opencodeMessageID(prompt.ID)
	if msgID != "" {
		body["id"] = msgID
	}
	if len(files) > 0 {
		body["files"] = files
	}
	p.mu.Lock()
	p.turnID = prompt.ID
	if msgID != "" {
		p.ownPromptIDs[msgID] = true
	}
	p.mu.Unlock()
	var inbox struct {
		ID string `json:"id"`
	}
	if err := p.driver.postData(ctx, "/api/session/"+url.PathEscape(p.id)+"/prompt", body, &inbox); err != nil {
		if msgID != "" {
			p.mu.Lock()
			delete(p.ownPromptIDs, msgID)
			p.mu.Unlock()
		}
		return mapAPIError(err)
	}
	if inbox.ID != "" {
		p.mu.Lock()
		p.ownPromptIDs[inbox.ID] = true
		p.mu.Unlock()
	}
	return nil
}

func (p *peer) startShell(ctx context.Context, turnID, command string) error {
	shellCtx, cancel := context.WithCancel(context.Background())
	p.mu.Lock()
	if p.shellCancel != nil {
		p.mu.Unlock()
		cancel()
		return protocol.ErrBusy
	}
	p.shellCancel = cancel
	p.shellTurn = turnID
	p.mu.Unlock()

	toolID := "shell-" + turnID
	start := time.Now()
	if p.sink.Emit != nil {
		p.sink.Emit(protocol.Event{
			Type:   protocol.ToolCall,
			TurnID: turnID,
			Tool:   buildTool(toolID, "shell", "in_progress", object{"command": command}, nil, nil, ""),
		})
	}
	go func() {
		defer func() {
			p.mu.Lock()
			p.shellCancel = nil
			p.shellTurn = ""
			p.mu.Unlock()
			cancel()
		}()
		err := p.driver.doJSON(shellCtx, true, http.MethodPost, "/api/session/"+url.PathEscape(p.id)+"/shell", object{"command": command}, nil)
		duration := time.Since(start).Milliseconds()
		status := "completed"
		terminal := protocol.Event{Type: protocol.Done, TurnID: turnID}
		var errText string
		if errors.Is(err, context.Canceled) || shellCtx.Err() != nil {
			status = "failed"
			terminal.Type = protocol.Cancelled
			errText = "cancelled"
		} else if err != nil {
			status = "failed"
			errText = err.Error()
			terminal.Type = protocol.Failed
			terminal.Text = errText
		}
		if p.sink.Emit != nil {
			p.sink.Emit(protocol.Event{
				Type:   protocol.ToolUpdate,
				TurnID: turnID,
				Tool:   buildTool(toolID, "shell", status, object{"command": command}, nil, object{"durationMs": duration}, errText),
			})
			p.sink.Emit(terminal)
		}
	}()
	_ = ctx
	return nil
}

func (p *peer) Cancel(ctx context.Context) error {
	p.mu.Lock()
	shellCancel := p.shellCancel
	p.mu.Unlock()
	if shellCancel != nil {
		shellCancel()
	}
	return mapAPIError(p.driver.doJSON(ctx, true, http.MethodPost, "/api/session/"+url.PathEscape(p.id)+"/interrupt", object{}, nil))
}

func (p *peer) Steer(ctx context.Context, prompt protocol.Prompt) (bool, error) {
	text, files := promptParts(prompt.Blocks)
	body := object{"text": text, "delivery": "steer"}
	msgID := opencodeMessageID(prompt.ID)
	if msgID != "" {
		body["id"] = msgID
	}
	if len(files) > 0 {
		body["files"] = files
	}
	if msgID != "" {
		p.mu.Lock()
		p.ownPromptIDs[msgID] = true
		p.mu.Unlock()
	}
	var inbox struct {
		ID string `json:"id"`
	}
	if err := p.driver.postData(ctx, "/api/session/"+url.PathEscape(p.id)+"/prompt", body, &inbox); err != nil {
		if msgID != "" {
			p.mu.Lock()
			delete(p.ownPromptIDs, msgID)
			p.mu.Unlock()
		}
		return false, mapAPIError(err)
	}
	if inbox.ID == "" {
		if msgID != "" {
			p.mu.Lock()
			delete(p.ownPromptIDs, msgID)
			p.mu.Unlock()
		}
		return false, protocol.ErrConflict
	}
	p.mu.Lock()
	p.steers = append(p.steers, steerEntry{inboxID: inbox.ID, promptID: prompt.ID, blocks: slices.Clone(prompt.Blocks)})
	if msgID != "" {
		delete(p.ownPromptIDs, msgID)
	}
	delete(p.ownPromptIDs, inbox.ID)
	var snapshot []protocol.InboxItem
	if slices.ContainsFunc(p.inbox, func(it ocInboxItem) bool { return it.ID == inbox.ID }) {
		snapshot = p.snapshotInboxLocked()
	}
	p.mu.Unlock()
	if snapshot != nil {
		p.emitInbox(snapshot)
	}
	return true, nil
}

func (p *peer) ClearQueue(ctx context.Context) (int, error) {
	p.mu.Lock()
	tracked := slices.Clone(p.steers)
	p.mu.Unlock()
	if len(tracked) == 0 {
		return 0, nil
	}
	var items []struct {
		ID string `json:"id"`
	}
	if err := p.driver.getData(ctx, true, "/api/session/"+url.PathEscape(p.id)+"/inbox", &items); err != nil {
		return 0, mapAPIError(err)
	}
	present := make(map[string]bool, len(items))
	for _, item := range items {
		if item.ID != "" {
			present[item.ID] = true
		}
	}
	removed := 0
	deleted := make(map[string]bool)
	failed := make(map[string]bool)
	for _, entry := range tracked {
		if !present[entry.inboxID] {
			deleted[entry.inboxID] = true
			continue
		}
		if err := p.driver.doJSON(ctx, true, http.MethodDelete, "/api/session/"+url.PathEscape(p.id)+"/inbox/"+url.PathEscape(entry.inboxID), nil, nil); err != nil {
			var ae *apiError
			if errors.As(err, &ae) && ae.Status == http.StatusNotFound {
				deleted[entry.inboxID] = true
				continue
			}
			failed[entry.inboxID] = true
			continue
		}
		deleted[entry.inboxID] = true
		removed++
	}
	var remaining []steerEntry
	for _, entry := range tracked {
		if failed[entry.inboxID] && !deleted[entry.inboxID] {
			remaining = append(remaining, entry)
		}
	}
	p.mu.Lock()
	p.steers = remaining
	var kept []ocInboxItem
	for _, it := range p.inbox {
		if !deleted[it.ID] {
			kept = append(kept, it)
		}
	}
	p.inbox = kept
	snapshot := p.snapshotInboxLocked()
	p.mu.Unlock()
	p.emitInbox(snapshot)
	return removed, nil
}

func (p *peer) Commands(ctx context.Context) ([]protocol.Command, error) {
	var rows []ocCommandInfo
	if err := p.driver.getData(ctx, false, withLocation("/api/command", p.cwd), &rows); err != nil {
		return nil, mapAPIError(err)
	}
	out := make([]protocol.Command, 0, len(rows))
	names := make([]string, 0, len(rows))
	for _, row := range rows {
		name := strings.TrimPrefix(strings.TrimSpace(row.Name), "/")
		if name == "" {
			continue
		}
		names = append(names, name)
		out = append(out, protocol.Command{
			Name:        name,
			Description: row.Description,
			Source:      "runtime",
		})
	}
	p.mu.Lock()
	p.commands = names
	p.mu.Unlock()
	return out, nil
}

func (p *peer) Compact(ctx context.Context, instructions string) (object, error) {
	if strings.TrimSpace(instructions) != "" {
		return nil, protocol.ErrInvalid
	}
	var before ocContextUsage
	_ = p.driver.getData(ctx, false, "/api/experimental/session/"+url.PathEscape(p.id)+"/context/usage", &before)

	waitCh := make(chan compactOutcome, 1)
	p.mu.Lock()
	if p.compactCh != nil {
		p.mu.Unlock()
		return nil, protocol.ErrBusy
	}
	p.compactCh = waitCh
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		if p.compactCh == waitCh {
			p.compactCh = nil
		}
		p.mu.Unlock()
	}()

	compactID := opencodeMessageID(fmt.Sprintf("compact:%s:%d", p.id, time.Now().UnixNano()))
	if compactID != "" {
		p.mu.Lock()
		p.ownPromptIDs[compactID] = true
		p.mu.Unlock()
	}
	if err := p.driver.postData(ctx, "/api/session/"+url.PathEscape(p.id)+"/compact", object{"id": compactID, "delivery": "steer"}, nil); err != nil {
		if compactID != "" {
			p.mu.Lock()
			delete(p.ownPromptIDs, compactID)
			p.mu.Unlock()
		}
		return nil, mapAPIError(err)
	}
	select {
	case <-ctx.Done():
		_ = p.Cancel(context.Background())
		return nil, ctx.Err()
	case <-p.done:
		return nil, errors.New("OpenCode 会话已断开")
	case outcome := <-waitCh:
		if outcome.err != nil {
			return nil, outcome.err
		}
		var after ocContextUsage
		_ = p.driver.getData(ctx, false, "/api/experimental/session/"+url.PathEscape(p.id)+"/context/usage", &after)
		event := protocol.Event{
			Type: protocol.CompactCompleted,
			Compaction: &protocol.Compaction{
				Reason:       "manual",
				TokensBefore: before.Window.Measured,
				TokensAfter:  after.Window.Measured,
			},
		}
		if after.Window.Limit > 0 {
			used := after.Window.Measured
			event.Context = &capri.ContextUsage{Used: &used, Size: after.Window.Limit}
		}
		if p.sink.Emit != nil {
			p.sink.Emit(event)
		}
		return object{"summary": outcome.text}, nil
	}
}

func (d *Driver) routeEvent(ev ocEvent) {
	// Extract sessionID if present.
	var probe struct {
		SessionID string `json:"sessionID"`
		ParentID  string `json:"parentID"`
		Form      *struct {
			SessionID string `json:"sessionID"`
		} `json:"form"`
		Info *struct {
			SessionID string `json:"sessionID"`
		} `json:"info"`
	}
	_ = json.Unmarshal(ev.Data, &probe)
	sid := probe.SessionID
	if sid == "" && probe.Form != nil {
		sid = probe.Form.SessionID
	}
	if sid == "" && probe.Info != nil {
		sid = probe.Info.SessionID
	}

	// Publish root archive lifecycle changes.
	switch ev.Type {
	case "session.created":
		if probe.ParentID != "" {
			d.registerChild(sid, probe.ParentID)
			if parent := d.getPeer(probe.ParentID); parent != nil {
				parent.handleChildEvent(ev)
			}
		} else {
			d.notifyArchive(sid)
		}
		return
	case "session.renamed", "session.archived", "session.unarchived", "session.deleted", "session.idle", "session.forked", "session.revert.committed":
		if d.parentOf(sid) == nil {
			d.notifyArchive(sid)
		}
	}

	if ev.Type == "mcp.status.changed" || ev.Type == "mcp.resources.changed" || ev.Type == "mcp.tools.changed" {
		for _, p := range d.snapshotPeers() {
			p.emit(protocol.Event{Type: protocol.MCPServersUpdated})
		}
		return
	}
	if ev.Type == "agent.updated" {
		for _, p := range d.snapshotPeers() {
			go func(target *peer) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if modes, err := target.readModes(ctx, true); err == nil {
					target.emit(protocol.Event{Type: protocol.Modes, Modes: &modes})
				}
			}(p)
		}
		return
	}
	if ev.Type == "model.updated" || ev.Type == "provider.updated" {
		for _, p := range d.snapshotPeers() {
			go func(target *peer) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				target.refreshModelCache(ctx)
				target.mu.Lock()
				model := target.model
				effort := target.effort
				target.mu.Unlock()
				if model != "" {
					target.emit(protocol.Event{Type: protocol.Model, Model: model, Effort: &effort})
				}
			}(p)
		}
		return
	}
	if ev.Type == "command.updated" || ev.Type == "skill.updated" {
		for _, p := range d.snapshotPeers() {
			p.mu.Lock()
			p.commands = nil
			p.mu.Unlock()
			go func(target *peer) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if cmds, err := target.Commands(ctx); err == nil {
					target.emit(protocol.Event{Type: protocol.CommandsUpdated, Commands: cmds})
				}
			}(p)
		}
		return
	}
	if ev.Type == "shell.exited" || ev.Type == "shell.deleted" {
		var data struct {
			ID     string `json:"id"`
			Exit   *int   `json:"exit"`
			Status string `json:"status"`
		}
		if json.Unmarshal(ev.Data, &data) != nil || data.ID == "" {
			return
		}
		for _, p := range d.snapshotPeers() {
			p.mu.Lock()
			task, ok := p.bgTasks[data.ID]
			if ok {
				delete(p.bgTasks, data.ID)
			}
			p.mu.Unlock()
			if !ok {
				continue
			}
			task.Running = false
			task.Failed = (data.Exit != nil && *data.Exit != 0) || (data.Status != "" && data.Status != "exited" && data.Status != "completed")
			if ev.Type == "shell.exited" {
				go func(target *peer, id string, doneTask capri.ActivityTask) {
					ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
					defer cancel()
					var out ocShellOutput
					_ = target.driver.getData(ctx, false, withLocation("/api/shell/"+url.PathEscape(id)+"/output?limit=262144", target.cwd), &out)
					target.emit(protocol.Event{Type: protocol.TaskCompleted, Task: &doneTask, Text: out.Output})
				}(p, data.ID, task)
			} else {
				p.emit(protocol.Event{Type: protocol.TaskCompleted, Task: &task})
			}
		}
		return
	}

	if sid == "" {
		return
	}
	if parent := d.parentOf(sid); parent != nil {
		parent.handleChildEvent(ev)
		return
	}
	if p := d.getPeer(sid); p != nil {
		p.handleEvent(ev)
	}
}

func (p *peer) snapshotInboxLocked() []protocol.InboxItem {
	out := make([]protocol.InboxItem, 0, len(p.inbox))
	for _, item := range p.inbox {
		promptID := ""
		for _, entry := range p.steers {
			if entry.inboxID == item.ID {
				promptID = entry.promptID
				break
			}
		}
		out = append(out, item.toProtocol(promptID))
	}
	return out
}

func (p *peer) emitInbox(items []protocol.InboxItem) {
	if items == nil {
		items = []protocol.InboxItem{}
	}
	p.emit(protocol.Event{Type: protocol.InboxUpdated, InboxItems: items})
}

func (p *peer) seedInbox() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var items []ocInboxItem
	if err := p.driver.getData(ctx, false, "/api/session/"+url.PathEscape(p.id)+"/inbox", &items); err != nil {
		return
	}
	p.mu.Lock()
	p.inbox = items
	snapshot := p.snapshotInboxLocked()
	p.mu.Unlock()
	if len(snapshot) > 0 {
		p.emitInbox(snapshot)
	}
}

func (p *peer) seedBackgroundTasks() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	jobs, err := p.driver.listJobs(ctx, p.id, "shell")
	if err != nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, job := range jobs {
		if job.Status != "running" {
			continue
		}
		taskID := cmp.Or(job.ShellID, job.ID)
		if taskID == "" {
			continue
		}
		if _, exists := p.bgTasks[taskID]; exists {
			continue
		}
		p.bgTasks[taskID] = capri.ActivityTask{
			TaskID:      taskID,
			SessionID:   p.publicID,
			Command:     job.Command,
			Description: job.Title,
			Running:     true,
		}
	}
}

func (p *peer) emit(event protocol.Event) {
	if p.sink.Emit != nil {
		p.sink.Emit(event)
	}
}

func (p *peer) clearRetry() {
	p.mu.Lock()
	was := p.retrying
	p.retrying = false
	p.mu.Unlock()
	if was {
		p.emit(protocol.Event{Type: protocol.RetryStatus, Retrying: false})
	}
}

func (p *peer) ensureStreamStartLocked(stamp int64) int64 {
	if p.stepFirstTokenMs == 0 {
		p.stepFirstTokenMs = cmp.Or(stamp, time.Now().UnixMilli())
	}
	return p.stepFirstTokenMs
}

func (p *peer) handleEvent(ev ocEvent) {
	switch ev.Type {
	case "session.step.started":
		var data struct {
			Model   ocModelRef `json:"model"`
			Started int64      `json:"started"`
		}
		if json.Unmarshal(ev.Data, &data) != nil {
			return
		}
		p.clearRetry()
		p.mu.Lock()
		p.stepStartMs = cmp.Or(data.Started, ev.Created, time.Now().UnixMilli())
		p.stepFirstTokenMs = 0
		p.stepStreamedMs = 0
		if full := data.Model.fullID(); full != "" {
			p.stepModel = full
		}
		p.mu.Unlock()

	case "session.step.first-token":
		p.clearRetry()
		p.mu.Lock()
		p.ensureStreamStartLocked(ev.Created)
		p.mu.Unlock()

	case "session.text.started":
		p.clearRetry()
		p.mu.Lock()
		p.ensureStreamStartLocked(ev.Created)
		p.mu.Unlock()

	case "session.text.delta":
		var data struct {
			Delta string `json:"delta"`
		}
		if json.Unmarshal(ev.Data, &data) != nil || data.Delta == "" {
			return
		}
		p.clearRetry()
		p.mu.Lock()
		start := p.ensureStreamStartLocked(ev.Created)
		p.mu.Unlock()
		p.emit(protocol.Event{
			Type:          protocol.Text,
			Text:          data.Delta,
			StreamStartMs: start,
			TimestampMs:   ev.Created,
		})

	case "session.reasoning.started":
		var data struct {
			AssistantMessageID string `json:"assistantMessageID"`
			Ordinal            int    `json:"ordinal"`
		}
		if json.Unmarshal(ev.Data, &data) != nil {
			return
		}
		key := fmt.Sprintf("%s:r:%d", data.AssistantMessageID, data.Ordinal)
		start := cmp.Or(ev.Created, time.Now().UnixMilli())
		p.mu.Lock()
		p.ensureStreamStartLocked(ev.Created)
		p.thoughts[key] = protocol.ThoughtSpan{ID: key, StartMs: start}
		p.mu.Unlock()

	case "session.reasoning.delta":
		var data struct {
			AssistantMessageID string `json:"assistantMessageID"`
			Ordinal            int    `json:"ordinal"`
			Delta              string `json:"delta"`
		}
		if json.Unmarshal(ev.Data, &data) != nil || data.Delta == "" {
			return
		}
		p.clearRetry()
		key := fmt.Sprintf("%s:r:%d", data.AssistantMessageID, data.Ordinal)
		p.mu.Lock()
		span, ok := p.thoughts[key]
		if !ok {
			span = protocol.ThoughtSpan{ID: key, StartMs: ev.Created}
			p.thoughts[key] = span
		}
		start := p.ensureStreamStartLocked(ev.Created)
		p.mu.Unlock()
		p.emit(protocol.Event{
			Type:          protocol.Thought,
			Text:          data.Delta,
			Thought:       span,
			StreamStartMs: start,
			TimestampMs:   ev.Created,
		})

	case "session.reasoning.ended":
		var data struct {
			AssistantMessageID string `json:"assistantMessageID"`
			Ordinal            int    `json:"ordinal"`
		}
		if json.Unmarshal(ev.Data, &data) != nil {
			return
		}
		key := fmt.Sprintf("%s:r:%d", data.AssistantMessageID, data.Ordinal)
		p.mu.Lock()
		span := p.thoughts[key]
		delete(p.thoughts, key)
		p.mu.Unlock()
		if span.ID == "" {
			span.ID = key
		}
		span.EndMs = cmp.Or(ev.Created, time.Now().UnixMilli())
		p.emit(protocol.Event{Type: protocol.Thought, Thought: span, TimestampMs: ev.Created})

	case "session.tool.input.started":
		var data struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		}
		if json.Unmarshal(ev.Data, &data) != nil || data.ID == "" {
			return
		}
		p.mu.Lock()
		p.ensureStreamStartLocked(ev.Created)
		p.tools[data.ID] = &pendingToolMeta{name: data.Name, startMs: cmp.Or(ev.Created, time.Now().UnixMilli())}
		p.mu.Unlock()

	case "session.tool.input.delta":
		var data struct {
			ID    string `json:"id"`
			Delta string `json:"delta"`
		}
		if json.Unmarshal(ev.Data, &data) != nil || data.Delta == "" {
			return
		}
		p.clearRetry()
		p.mu.Lock()
		streamStart := p.ensureStreamStartLocked(ev.Created)
		p.mu.Unlock()
		p.emit(protocol.Event{
			Type:          protocol.StreamDelta,
			Text:          data.Delta,
			StreamStartMs: streamStart,
			TimestampMs:   ev.Created,
		})

	case "session.tool.called":
		var data struct {
			ID    string `json:"id"`
			Input object `json:"input"`
		}
		if json.Unmarshal(ev.Data, &data) != nil || data.ID == "" {
			return
		}
		p.mu.Lock()
		meta := p.tools[data.ID]
		if meta == nil {
			meta = &pendingToolMeta{startMs: cmp.Or(ev.Created, time.Now().UnixMilli())}
			p.tools[data.ID] = meta
		}
		meta.input = data.Input
		name := meta.name
		p.mu.Unlock()
		p.emit(protocol.Event{
			Type: protocol.ToolCall,
			Tool: buildTool(data.ID, name, "in_progress", data.Input, nil, nil, ""),
		})

	case "session.tool.progress":
		var data struct {
			ID       string `json:"id"`
			Metadata object `json:"metadata"`
		}
		if json.Unmarshal(ev.Data, &data) != nil || data.ID == "" {
			return
		}
		p.mu.Lock()
		meta := p.tools[data.ID]
		name := ""
		var input object
		if meta != nil {
			name, input = meta.name, meta.input
			if sid := firstString(data.Metadata, "shellID", "shellId"); sid != "" {
				meta.shellID = sid
			}
		}
		p.mu.Unlock()
		tool := buildTool(data.ID, name, "in_progress", input, nil, data.Metadata, "")
		tool.Extra["transient"] = true
		p.emit(protocol.Event{Type: protocol.ToolUpdate, Tool: tool})

	case "session.tool.success":
		var data struct {
			ID       string          `json:"id"`
			Content  []ocToolContent `json:"content"`
			Metadata object          `json:"metadata"`
		}
		if json.Unmarshal(ev.Data, &data) != nil || data.ID == "" {
			return
		}
		p.mu.Lock()
		meta := p.tools[data.ID]
		delete(p.tools, data.ID)
		p.mu.Unlock()
		name, start := "", int64(0)
		var input object
		if meta != nil {
			name, start, input = meta.name, meta.startMs, meta.input
		}
		m := data.Metadata
		if start > 0 && ev.Created >= start {
			if m == nil {
				m = object{}
			}
			if _, has := m["durationMs"]; !has {
				m["durationMs"] = ev.Created - start
			}
		}
		p.emit(protocol.Event{
			Type: protocol.ToolUpdate,
			Tool: buildTool(data.ID, name, "completed", input, data.Content, m, ""),
		})

	case "session.tool.failed":
		var data struct {
			ID       string            `json:"id"`
			Error    ocStructuredError `json:"error"`
			Content  []ocToolContent   `json:"content"`
			Metadata object            `json:"metadata"`
		}
		if json.Unmarshal(ev.Data, &data) != nil || data.ID == "" {
			return
		}
		p.mu.Lock()
		meta := p.tools[data.ID]
		delete(p.tools, data.ID)
		p.mu.Unlock()
		name, start := "", int64(0)
		var input object
		if meta != nil {
			name, start, input = meta.name, meta.startMs, meta.input
		}
		m := data.Metadata
		if start > 0 && ev.Created >= start {
			if m == nil {
				m = object{}
			}
			if _, has := m["durationMs"]; !has {
				m["durationMs"] = ev.Created - start
			}
		}
		p.emit(protocol.Event{
			Type: protocol.ToolUpdate,
			Tool: buildTool(data.ID, name, "failed", input, data.Content, m, cmp.Or(data.Error.Message, "tool failed")),
		})

	case "session.step.streamed":
		p.mu.Lock()
		p.stepStreamedMs = cmp.Or(ev.Created, time.Now().UnixMilli())
		p.mu.Unlock()

	case "session.step.ended":
		var data struct {
			Cost   *float64 `json:"cost"`
			Tokens ocTokens `json:"tokens"`
		}
		if json.Unmarshal(ev.Data, &data) != nil {
			return
		}
		p.mu.Lock()
		start := p.stepStartMs
		firstTok := p.stepFirstTokenMs
		streamed := cmp.Or(p.stepStreamedMs, ev.Created, time.Now().UnixMilli())
		p.stepStartMs = 0
		p.stepFirstTokenMs = 0
		p.stepStreamedMs = 0
		model := cmp.Or(p.stepModel, p.model)
		size := p.windows[model]
		p.mu.Unlock()
		apiDur := int64(0)
		if start > 0 && streamed > start {
			apiDur = streamed - start
		}
		genDur := int64(0)
		if firstTok > 0 && (start == 0 || firstTok >= start) && streamed > firstTok {
			genDur = streamed - firstTok
		}
		ttft := int64(0)
		if start > 0 && firstTok >= start {
			ttft = firstTok - start
		}
		delta := data.Tokens.toDelta(data.Cost, apiDur)
		delta.GenDurationMs = genDur
		delta.FirstTokenMs = ttft
		used := data.Tokens.Input + data.Tokens.Cache.Read + data.Tokens.Cache.Write
		var ctxUsage *capri.ContextUsage
		if used > 0 || size > 0 {
			ctxUsage = &capri.ContextUsage{Used: intPtr(used), Size: size}
		}
		p.emit(protocol.Event{
			Type:    protocol.Usage,
			Model:   model,
			Usage:   delta,
			Context: ctxUsage,
		})

	case "session.step.failed":
		var data struct {
			Error  ocStructuredError `json:"error"`
			Cost   *float64          `json:"cost"`
			Tokens *ocTokens         `json:"tokens"`
		}
		if json.Unmarshal(ev.Data, &data) != nil {
			return
		}
		p.mu.Lock()
		start := p.stepStartMs
		firstTok := p.stepFirstTokenMs
		streamed := cmp.Or(p.stepStreamedMs, ev.Created, time.Now().UnixMilli())
		p.stepStartMs = 0
		p.stepFirstTokenMs = 0
		p.stepStreamedMs = 0
		model := cmp.Or(p.stepModel, p.model)
		p.mu.Unlock()
		if (data.Tokens != nil && !data.Tokens.zero()) || (data.Cost != nil && *data.Cost > 0) {
			var tok ocTokens
			if data.Tokens != nil {
				tok = *data.Tokens
			}
			apiDur := int64(0)
			if start > 0 && streamed > start {
				apiDur = streamed - start
			}
			genDur := int64(0)
			if firstTok > 0 && (start == 0 || firstTok >= start) && streamed > firstTok {
				genDur = streamed - firstTok
			}
			ttft := int64(0)
			if start > 0 && firstTok >= start {
				ttft = firstTok - start
			}
			delta := tok.toDelta(data.Cost, apiDur)
			delta.GenDurationMs = genDur
			delta.FirstTokenMs = ttft
			p.emit(protocol.Event{
				Type:  protocol.Usage,
				Model: model,
				Usage: delta,
			})
		}

	case "session.usage.updated":
		var data struct {
			Cost   float64  `json:"cost"`
			Tokens ocTokens `json:"tokens"`
		}
		if json.Unmarshal(ev.Data, &data) != nil {
			return
		}
		// Cumulative session totals — keep for RefreshStats reconciliation;
		// never emit as a UsageDelta or it would double-count with step.ended.
		p.mu.Lock()
		p.sessionCost = data.Cost
		p.sessionTokens = data.Tokens
		p.hasSessionUsage = true
		p.mu.Unlock()

	case "session.retry.scheduled":
		p.mu.Lock()
		p.retrying = true
		p.mu.Unlock()
		p.emit(protocol.Event{Type: protocol.RetryStatus, Retrying: true})

	case "session.compaction.started":
		var data struct {
			Reason string `json:"reason"`
		}
		if json.Unmarshal(ev.Data, &data) != nil {
			return
		}
		if data.Reason == "auto" {
			p.emit(protocol.Event{Type: protocol.CompactStarted, Compaction: &protocol.Compaction{Reason: "auto"}})
		}

	case "session.compaction.ended":
		var data struct {
			Reason string    `json:"reason"`
			Text   string    `json:"text"`
			Cost   *float64  `json:"cost"`
			Tokens *ocTokens `json:"tokens"`
		}
		if json.Unmarshal(ev.Data, &data) != nil {
			return
		}
		if (data.Tokens != nil && !data.Tokens.zero()) || (data.Cost != nil && *data.Cost > 0) {
			var tok ocTokens
			if data.Tokens != nil {
				tok = *data.Tokens
			}
			p.mu.Lock()
			model := cmp.Or(p.stepModel, p.model)
			p.mu.Unlock()
			p.emit(protocol.Event{
				Type:  protocol.Usage,
				Model: model,
				Usage: tok.toDelta(data.Cost, 0),
			})
		}
		if data.Reason == "manual" {
			p.mu.Lock()
			ch := p.compactCh
			p.mu.Unlock()
			if ch != nil {
				select {
				case ch <- compactOutcome{text: data.Text}:
				default:
				}
			}
		} else {
			p.emit(protocol.Event{Type: protocol.CompactCompleted, Compaction: &protocol.Compaction{Reason: "auto"}})
		}

	case "session.compaction.failed":
		var data struct {
			Reason string            `json:"reason"`
			Error  ocStructuredError `json:"error"`
			Cost   *float64          `json:"cost"`
			Tokens *ocTokens         `json:"tokens"`
		}
		if json.Unmarshal(ev.Data, &data) != nil {
			return
		}
		if (data.Tokens != nil && !data.Tokens.zero()) || (data.Cost != nil && *data.Cost > 0) {
			var tok ocTokens
			if data.Tokens != nil {
				tok = *data.Tokens
			}
			p.mu.Lock()
			model := cmp.Or(p.stepModel, p.model)
			p.mu.Unlock()
			p.emit(protocol.Event{
				Type:  protocol.Usage,
				Model: model,
				Usage: tok.toDelta(data.Cost, 0),
			})
		}
		msg := cmp.Or(data.Error.Message, "压缩失败")
		if data.Reason == "manual" {
			p.mu.Lock()
			ch := p.compactCh
			p.mu.Unlock()
			if ch != nil {
				select {
				case ch <- compactOutcome{err: errors.New(msg)}:
				default:
				}
			}
		} else {
			p.emit(protocol.Event{Type: protocol.CompactFailed, Text: msg, Compaction: &protocol.Compaction{Reason: "auto"}})
		}

	case "session.inbox.enqueued":
		var data struct {
			InboxID string `json:"inboxID"`
			Item    struct {
				Type     string          `json:"type"`
				Delivery string          `json:"delivery"`
				Payload  json.RawMessage `json:"payload"`
			} `json:"item"`
		}
		if json.Unmarshal(ev.Data, &data) != nil || data.InboxID == "" {
			return
		}
		entry := ocInboxItem{
			ID:        data.InboxID,
			SessionID: p.id,
			Type:      data.Item.Type,
			Delivery:  data.Item.Delivery,
			Payload:   data.Item.Payload,
		}
		entry.Time.Created = ev.Created
		p.mu.Lock()
		if idx := slices.IndexFunc(p.inbox, func(it ocInboxItem) bool { return it.ID == data.InboxID }); idx >= 0 {
			p.inbox[idx] = entry
		} else {
			p.inbox = append(p.inbox, entry)
		}
		snapshot := p.snapshotInboxLocked()
		p.mu.Unlock()
		p.emitInbox(snapshot)

	case "session.inbox.delivery.changed":
		var data struct {
			InboxID  string `json:"inboxID"`
			Delivery string `json:"delivery"`
		}
		if json.Unmarshal(ev.Data, &data) != nil || data.InboxID == "" {
			return
		}
		var cancelled *steerEntry
		p.mu.Lock()
		if idx := slices.IndexFunc(p.inbox, func(it ocInboxItem) bool { return it.ID == data.InboxID }); idx >= 0 {
			p.inbox[idx].Delivery = data.Delivery
		}
		if data.Delivery == "queue" {
			if idx := slices.IndexFunc(p.steers, func(e steerEntry) bool { return e.inboxID == data.InboxID }); idx >= 0 {
				entry := p.steers[idx]
				cancelled = &entry
				p.steers = slices.Delete(p.steers, idx, idx+1)
			}
		}
		snapshot := p.snapshotInboxLocked()
		p.mu.Unlock()
		if cancelled != nil && cancelled.promptID != "" {
			p.emit(protocol.Event{Type: protocol.SteerCancelled, TurnID: cancelled.promptID})
		}
		p.emitInbox(snapshot)

	case "session.inbox.cancelled":
		var data struct {
			InboxID string `json:"inboxID"`
		}
		if json.Unmarshal(ev.Data, &data) != nil || data.InboxID == "" {
			return
		}
		var cancelled *steerEntry
		p.mu.Lock()
		if idx := slices.IndexFunc(p.inbox, func(it ocInboxItem) bool { return it.ID == data.InboxID }); idx >= 0 {
			p.inbox = slices.Delete(p.inbox, idx, idx+1)
		}
		delete(p.ownPromptIDs, data.InboxID)
		if idx := slices.IndexFunc(p.steers, func(e steerEntry) bool { return e.inboxID == data.InboxID }); idx >= 0 {
			entry := p.steers[idx]
			cancelled = &entry
			p.steers = slices.Delete(p.steers, idx, idx+1)
		}
		snapshot := p.snapshotInboxLocked()
		p.mu.Unlock()
		if cancelled != nil && cancelled.promptID != "" {
			p.emit(protocol.Event{Type: protocol.SteerCancelled, TurnID: cancelled.promptID})
		}
		p.emitInbox(snapshot)

	case "session.inbox.delivered":
		var data struct {
			InboxID string `json:"inboxID"`
		}
		if json.Unmarshal(ev.Data, &data) != nil || data.InboxID == "" {
			return
		}
		var popped *ocInboxItem
		var delivered *steerEntry
		var own bool
		p.mu.Lock()
		if idx := slices.IndexFunc(p.inbox, func(it ocInboxItem) bool { return it.ID == data.InboxID }); idx >= 0 {
			item := p.inbox[idx]
			popped = &item
			p.inbox = slices.Delete(p.inbox, idx, idx+1)
		}
		if idx := slices.IndexFunc(p.steers, func(e steerEntry) bool { return e.inboxID == data.InboxID }); idx >= 0 {
			entry := p.steers[idx]
			delivered = &entry
			p.steers = slices.Delete(p.steers, idx, idx+1)
		} else if p.ownPromptIDs[data.InboxID] {
			own = true
			delete(p.ownPromptIDs, data.InboxID)
		}
		snapshot := p.snapshotInboxLocked()
		p.mu.Unlock()
		p.emitInbox(snapshot)
		if delivered != nil {
			p.emit(protocol.Event{Type: protocol.SteerDrained, Drained: 1})
			p.emit(protocol.Event{Type: protocol.Dequeue, Steered: delivered.blocks})
		} else if !own && popped != nil && popped.Type == "user" {
			_, _, blocks := popped.extractUser()
			if len(blocks) > 0 {
				p.emit(protocol.Event{
					Type: protocol.NativeInput,
					Submission: &protocol.Prompt{
						ID:       data.InboxID,
						Behavior: capri.Steer,
						Blocks:   blocks,
					},
				})
			}
		}

	case "session.execution.succeeded":
		p.clearRetry()
		p.emit(protocol.Event{Type: protocol.Done})

	case "session.execution.failed":
		var data struct {
			Error ocStructuredError `json:"error"`
		}
		_ = json.Unmarshal(ev.Data, &data)
		p.clearRetry()
		p.emit(protocol.Event{Type: protocol.Failed, Text: cmp.Or(data.Error.Message, "OpenCode 执行失败")})

	case "session.execution.interrupted":
		var data struct {
			Reason string `json:"reason"`
		}
		_ = json.Unmarshal(ev.Data, &data)
		p.clearRetry()
		if data.Reason == "user" || data.Reason == "" {
			p.emit(protocol.Event{Type: protocol.Cancelled})
		} else {
			p.emit(protocol.Event{Type: protocol.Failed, Text: "会话已中断 (" + data.Reason + ")"})
		}

	case "session.model.selected":
		var data struct {
			Model ocModelRef `json:"model"`
		}
		if json.Unmarshal(ev.Data, &data) != nil {
			return
		}
		full := data.Model.fullID()
		if full == "" {
			return
		}
		effort := data.Model.Variant
		p.mu.Lock()
		p.model = full
		p.effort = effort
		size := p.windows[full]
		p.mu.Unlock()
		evOut := protocol.Event{Type: protocol.Model, Model: full, Effort: &effort}
		if size > 0 {
			evOut.Context = &capri.ContextUsage{Size: size}
		}
		p.emit(evOut)

	case "session.agent.selected":
		var data struct {
			Agent string `json:"agent"`
		}
		if json.Unmarshal(ev.Data, &data) != nil || data.Agent == "" {
			return
		}
		p.mu.Lock()
		changed := p.agent != data.Agent
		p.agent = data.Agent
		perm := cmp.Or(p.permission, permDefault)
		p.mu.Unlock()
		if changed {
			p.emit(protocol.Event{
				Type:  protocol.Modes,
				Modes: &capri.RuntimeModes{Permission: perm, AgentPreset: data.Agent},
			})
		}

	case "session.permissions":
		var data struct {
			Permissions []ocPermissionRule `json:"permissions"`
		}
		if json.Unmarshal(ev.Data, &data) != nil {
			return
		}
		next := inferPermission(data.Permissions)
		var customRules []ocPermissionRule
		if next == permCustom {
			customRules = slices.Clone(data.Permissions)
		}
		p.mu.Lock()
		changed := p.permission != next || (next == permCustom && len(p.customRules) != len(customRules))
		p.permission = next
		p.customRules = customRules
		agent := cmp.Or(p.agent, "build")
		p.mu.Unlock()
		if changed {
			p.emit(protocol.Event{
				Type:  protocol.Modes,
				Modes: &capri.RuntimeModes{Permission: next, AgentPreset: agent, Options: permissionOptionsFor(next, len(customRules), true)},
			})
		}

	case "permission.asked":
		var req ocPermissionRequest
		if json.Unmarshal(ev.Data, &req) == nil && req.ID != "" {
			p.askPermission(req)
		}

	case "permission.replied":
		var data struct {
			RequestID string `json:"requestID"`
		}
		if json.Unmarshal(ev.Data, &data) == nil && data.RequestID != "" && p.sink.WithdrawInteraction != nil {
			p.sink.WithdrawInteraction("perm:" + data.RequestID)
		}

	case "form.created":
		var data struct {
			Form ocFormInfo `json:"form"`
		}
		if json.Unmarshal(ev.Data, &data) == nil && data.Form.ID != "" {
			p.askForm(data.Form)
		}

	case "form.replied", "form.cancelled":
		var data struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(ev.Data, &data) == nil && data.ID != "" && p.sink.WithdrawInteraction != nil {
			p.sink.WithdrawInteraction("form:" + data.ID)
		}

	case "session.shell.started":
		var data struct {
			Shell ocShellInfo `json:"shell"`
		}
		if json.Unmarshal(ev.Data, &data) != nil || data.Shell.ID == "" {
			return
		}
		p.mu.Lock()
		if _, exists := p.bgTasks[data.Shell.ID]; exists {
			p.mu.Unlock()
			return
		}
		if p.shellTurn != "" && data.Shell.ID == "shell-"+p.shellTurn {
			p.mu.Unlock()
			return
		}
		task := capri.ActivityTask{
			TaskID:    data.Shell.ID,
			SessionID: p.publicID,
			Command:   data.Shell.Command,
			Running:   true,
		}
		p.bgTasks[data.Shell.ID] = task
		p.mu.Unlock()
		p.emit(protocol.Event{Type: protocol.TaskBackgrounded, Task: &task})

	case "session.shell.ended":
		var data struct {
			Shell  ocShellInfo   `json:"shell"`
			Output ocShellOutput `json:"output"`
		}
		if json.Unmarshal(ev.Data, &data) != nil || data.Shell.ID == "" {
			return
		}
		p.mu.Lock()
		task, wasRunning := p.bgTasks[data.Shell.ID]
		if wasRunning {
			delete(p.bgTasks, data.Shell.ID)
		}
		p.mu.Unlock()
		if !wasRunning {
			return
		}
		task.Running = false
		task.Command = cmp.Or(data.Shell.Command, task.Command)
		task.Failed = (data.Shell.Exit != nil && *data.Shell.Exit != 0) || (data.Shell.Status != "" && data.Shell.Status != "exited")
		p.emit(protocol.Event{Type: protocol.TaskCompleted, Task: &task, Text: data.Output.Output})

	case "experimental.job.updated":
		var data struct {
			Info ocJob `json:"info"`
		}
		if json.Unmarshal(ev.Data, &data) != nil {
			return
		}
		if data.Info.Kind == "subagent" {
			if data.Info.ChildSessionID == "" {
				return
			}
			p.driver.registerChild(data.Info.ChildSessionID, p.id)
			if data.Info.Status == "running" {
				canMsg := true
				row := capri.ActivitySubagent{
					SubagentID:       data.Info.ChildSessionID,
					ParentSessionID:  p.publicID,
					SubagentType:     data.Info.Agent,
					Description:      cmp.Or(data.Info.Description, data.Info.Title),
					StartedAtEpochMs: cmp.Or(data.Info.Time.Started, ev.Created, time.Now().UnixMilli()),
					CanMessage:       &canMsg,
				}
				p.mu.Lock()
				_, exists := p.subagents[data.Info.ChildSessionID]
				if !exists {
					p.subagents[data.Info.ChildSessionID] = row
				}
				p.mu.Unlock()
				if !exists {
					p.emit(protocol.Event{Type: protocol.SubagentSpawned, Subagent: &row})
				}
			}
			return
		}
		taskID := cmp.Or(data.Info.ShellID, data.Info.ID)
		if taskID == "" {
			return
		}
		switch data.Info.Status {
		case "running":
			p.mu.Lock()
			if existing, exists := p.bgTasks[taskID]; exists {
				existing.Command = cmp.Or(existing.Command, data.Info.Command)
				existing.Description = cmp.Or(existing.Description, data.Info.Title)
				p.bgTasks[taskID] = existing
				p.mu.Unlock()
				return
			}
			toolCallID := ""
			if data.Info.ShellID != "" {
				for id, meta := range p.tools {
					if meta.shellID != "" && meta.shellID == data.Info.ShellID {
						toolCallID = id
						break
					}
				}
			}
			if toolCallID == "" && data.Info.Command != "" {
				for id, meta := range p.tools {
					if mapToolKind(meta.name) == "execute" && firstString(meta.input, "command") == data.Info.Command {
						toolCallID = id
						break
					}
				}
			}
			cmd := data.Info.Command
			desc := data.Info.Title
			if data.Info.Kind != "shell" {
				cmd = cmp.Or(cmd, data.Info.Kind)
				desc = cmp.Or(desc, data.Info.Path)
			}
			task := capri.ActivityTask{
				TaskID:      taskID,
				ToolCallID:  toolCallID,
				SessionID:   p.publicID,
				Command:     cmd,
				Description: desc,
				Running:     true,
			}
			p.bgTasks[taskID] = task
			p.mu.Unlock()
			p.emit(protocol.Event{Type: protocol.TaskBackgrounded, Task: &task})

		case "completed", "error", "cancelled":
			p.mu.Lock()
			task, wasRunning := p.bgTasks[taskID]
			if !wasRunning {
				p.mu.Unlock()
				return
			}
			delete(p.bgTasks, taskID)
			p.mu.Unlock()
			task.Running = false
			task.Failed = data.Info.Status != "completed"
			task.Command = cmp.Or(data.Info.Command, task.Command)
			task.Description = cmp.Or(data.Info.Title, data.Info.Path, task.Description)
			if shellID := data.Info.ShellID; shellID != "" {
				go func(id string, doneTask capri.ActivityTask) {
					ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
					defer cancel()
					var out ocShellOutput
					_ = p.driver.getData(ctx, false, withLocation("/api/shell/"+url.PathEscape(id)+"/output?limit=262144", p.cwd), &out)
					p.emit(protocol.Event{Type: protocol.TaskCompleted, Task: &doneTask, Text: out.Output})
				}(shellID, task)
				return
			}
			p.emit(protocol.Event{Type: protocol.TaskCompleted, Task: &task, Text: cmp.Or(data.Info.Output, data.Info.Error)})
		}
	}
}

func (p *peer) handleChildEvent(ev ocEvent) {
	switch ev.Type {
	case "session.created":
		var data struct {
			SessionID string `json:"sessionID"`
			Title     string `json:"title"`
			Agent     string `json:"agent"`
		}
		if json.Unmarshal(ev.Data, &data) != nil || data.SessionID == "" {
			return
		}
		canMsg := true
		row := capri.ActivitySubagent{
			SubagentID:       data.SessionID,
			ParentSessionID:  p.publicID,
			SubagentType:     data.Agent,
			Description:      data.Title,
			StartedAtEpochMs: cmp.Or(ev.Created, time.Now().UnixMilli()),
			CanMessage:       &canMsg,
		}
		p.mu.Lock()
		p.subagents[data.SessionID] = row
		p.mu.Unlock()
		p.emit(protocol.Event{Type: protocol.SubagentSpawned, Subagent: &row})

	case "session.execution.succeeded", "session.execution.failed", "session.execution.interrupted":
		var data struct {
			SessionID string            `json:"sessionID"`
			Error     ocStructuredError `json:"error"`
		}
		if json.Unmarshal(ev.Data, &data) != nil || data.SessionID == "" {
			return
		}
		p.mu.Lock()
		row, ok := p.subagents[data.SessionID]
		if ok {
			delete(p.subagents, data.SessionID)
		}
		p.mu.Unlock()
		if !ok {
			canMsg := true
			row = capri.ActivitySubagent{SubagentID: data.SessionID, ParentSessionID: p.publicID, CanMessage: &canMsg}
		}
		status := "completed"
		text := ""
		switch ev.Type {
		case "session.execution.failed":
			status = "failed"
			text = data.Error.Message
		case "session.execution.interrupted":
			status = "cancelled"
		case "session.execution.succeeded":
			go func(childID string, sub capri.ActivitySubagent) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				reply := p.driver.latestChildReply(ctx, childID)
				p.emit(protocol.Event{Type: protocol.SubagentFinished, Subagent: &sub, SubagentStatus: "completed", Text: reply})
			}(data.SessionID, row)
			return
		}
		p.emit(protocol.Event{Type: protocol.SubagentFinished, Subagent: &row, SubagentStatus: status, Text: text})
	}
}
