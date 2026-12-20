package rpc

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type object = map[string]any

type Driver struct {
	Kind      string
	Bin       string
	Env       []string
	start     sync.Mutex
	mu        sync.RWMutex
	client    *stdio.Client
	peers     map[string]*peer
	search    *codexSearch // only one catalog operation holds start at a time
	images    bool
	scheduler dshScheduler

	archiveClosed atomic.Bool
	previewMu     sync.Mutex
	previewAt     time.Time
	preview       capri.ModelCatalog
	previewModes  capri.RuntimeModes
}

type peer struct {
	codex         codexState
	streams       codexStreams
	logins        sync.Map // MCP login ID -> codexLogin, scoped to this thread
	resources     atomic.Bool
	scheduled     atomic.Bool
	driver        *Driver
	client        *stdio.Client
	sink          protocol.Sink
	id            string
	publicID, cwd string
	mu            sync.Mutex
	model         string
	effort        string
	turn          string
	permission    string
	options       []any
	images        bool
	tools         map[string]*pendingTool
	dshBudget     *dshTurnBudget
}

func (driver *Driver) Info() capri.RuntimeInfo {
	caps := map[string]bool{
		capri.ModelPreview: true, capri.ModelPreference: true, capri.SessionModes: true,
		capri.ModelCatalogCap: true, capri.ClientResponseCap: true, capri.FileReferences: true,
		capri.SessionInfo: true, capri.SessionStats: true, capri.ModelSwitch: true,
		capri.ReasoningEffort: true, capri.Permissions: true, capri.Images: true,
		capri.ContextUsageCap: true, capri.InteractiveQuestions: true,
		capri.SessionUsage: true, capri.Compact: true, capri.CompactNoArgs: true, capri.Shell: true,
		capri.NativeHistorySearch: true, capri.NativeArchive: true,
		capri.Clone: true, capri.Fork: true, capri.ForkIncludesTurn: true,
		capri.Steer: true, capri.QueueInterject: true,
		capri.FollowUp: true, capri.HostQueue: true, capri.QueueEdit: true,
		capri.QueueClear: true, capri.QueueReorder: true, capri.QueueRemove: true,
	}
	name := "Codex"
	if driver.Kind == "dsh" {
		name = "DeepSeek Harness"
		caps[capri.NativeDelete] = driver.supportsDSHDelete()
		for _, key := range []string{
			capri.ImageHandshake, capri.Commands, capri.NativeGoalCommand, capri.AgentPresets,
			capri.TaskList, capri.TaskOutput, capri.TaskKill, capri.SubagentList, capri.SubagentCancel, capri.SubagentMessage,
			capri.LiteralSlashPadding, capri.DSHSkills, capri.DSHTeam, capri.DSHTeamManage,
		} {
			caps[key] = true
		}
	} else if driver.Kind == "codex" {
		caps[capri.RewindConversation] = true
		caps[capri.NativeDelete] = true
		for _, key := range []string{capri.TaskList, capri.TaskKill, capri.TaskOutput, capri.SubagentList, capri.SubagentCancel, capri.SubagentMessage} {
			caps[key] = true
		}
	}
	driver.catalogCapabilities(caps)
	return capri.RuntimeInfo{ID: driver.Kind, Name: name, Available: driver.Bin != "", Capabilities: caps}
}

func call(client *stdio.Client, ctx context.Context, method string, params object) (object, error) {
	return client.Call(ctx, object{"jsonrpc": "2.0", "method": method, "params": params})
}

func notify(client *stdio.Client, method string, params object) error {
	return client.Send(object{"jsonrpc": "2.0", "method": method, "params": params})
}

func (driver *Driver) connect(ctx context.Context) (*stdio.Client, error) {
	if driver.client != nil {
		select {
		case <-driver.client.Done():
			driver.mu.Lock()
			driver.client = nil
			driver.mu.Unlock()
		default:
			return driver.client, nil
		}
	}
	var args []string
	var releasePatch func()
	if driver.Kind == "dsh" {
		patch, cleanup, err := harnessPatch()
		if err != nil {
			return nil, err
		}
		releasePatch = cleanup
		args = append(args, "--patch", patch)
	}
	client, images, err := driver.spawn(ctx, args...)
	if err != nil {
		if releasePatch != nil {
			releasePatch()
		}
		return nil, err
	}
	// DSH's configuration editor reconciles every layer, including --patch,
	// during a live settings or plugin update.
	if releasePatch != nil {
		go func() {
			<-client.Done()
			releasePatch()
		}()
	}
	driver.mu.Lock()
	driver.client = client
	driver.scheduler.active = false
	driver.scheduler.targets = nil
	driver.images = images
	driver.peers = map[string]*peer{}
	driver.mu.Unlock()
	return client, nil
}

func (driver *Driver) spawn(ctx context.Context, extra ...string) (*stdio.Client, bool, error) {
	client, reply, err := driver.spawnInitialized(ctx, extra...)
	images := stdio.Map(stdio.Map(reply["agentCapabilities"])["promptCapabilities"])["image"] == true
	return client, images, err
}

func (driver *Driver) codexClientInfo(ctx context.Context, home string) object {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	env := stdio.WithBinPath(driver.Bin, driver.Env)
	output, _ := stdio.RunCommand(ctx, driver.Bin, env, home, "--version")
	version := ""
	fields := strings.Fields(stdio.Text(output))
	if len(fields) >= 2 && (fields[0] == "codex-cli" || fields[0] == "codex") {
		version = fields[1]
	}
	return object{"name": "codex-tui", "version": version}
}

func (driver *Driver) spawnInitialized(ctx context.Context, extra ...string) (*stdio.Client, object, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return nil, nil, err
	}
	args := append([]string{"--profile", "acp"}, extra...)
	initialize := object{"protocolVersion": 1, "clientCapabilities": object{}}
	if driver.Kind == "codex" {
		args = []string{"app-server"}
		initialize = object{
			"clientInfo":   driver.codexClientInfo(ctx, home),
			"capabilities": object{"experimentalApi": true},
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	client, err := stdio.Spawn(driver.Bin, home, driver.Env, args, driver.receive)
	if err != nil {
		return nil, nil, err
	}
	reply, err := call(client, ctx, "initialize", initialize)
	if err == nil && driver.Kind == "codex" {
		err = notify(client, "initialized", object{})
	}
	if err == nil && driver.Kind == "dsh" && reply["protocolVersion"] != float64(1) {
		err = errors.New("DSH 未协商 ACP v1")
	}
	if err != nil {
		client.Close()
		return nil, nil, err
	}
	return client, reply, nil
}

func (driver *Driver) Open(ctx context.Context, record protocol.OpenOptions, sink protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	driver.start.Lock()
	defer driver.start.Unlock()
	client, err := driver.connect(ctx)
	if err != nil {
		return nil, protocol.OpenResult{}, err
	}
	connection := &peer{publicID: record.ID, cwd: record.Cwd, driver: driver, client: client, sink: sink, id: record.NativeID, model: record.Model, effort: record.Effort, images: driver.images}
	if driver.Kind == "codex" {
		connection.codex.fast = record.Fast
		connection.permission = defaultCodexPermission
		if record.Permission != "" || record.Plan != nil {
			_, err = connection.Modes(ctx, capri.ModePatch{Permission: record.Permission, Plan: record.Plan})
		}
		if err == nil {
			err = connection.openCodex(ctx, record.Cwd)
		}
	} else {
		err = connection.openDSH(ctx, record.Cwd, record.AgentPreset)
	}
	if err == nil && (connection.id == "" || record.NativeID != "" && record.NativeID != connection.id) {
		err = errors.New("Agent 返回的原生会话 ID 不匹配")
	}
	if err != nil {
		if driver.unused() {
			client.Close()
		}
		return nil, protocol.OpenResult{}, err
	}
	result := protocol.OpenResult{NativeID: connection.id, Model: connection.model, Effort: connection.effort, Fast: connection.codex.fast}
	driver.mu.Lock()
	defer driver.mu.Unlock()
	if driver.peers[connection.id] != nil {
		return nil, protocol.OpenResult{}, errors.New("原生会话已打开")
	}
	driver.peers[connection.id] = connection
	connection.scheduled.Store(driver.scheduler.targets[connection.id])
	return connection, result, nil
}

func (driver *Driver) receive(client *stdio.Client, frame object) {
	params := stdio.Map(frame["params"])
	if driver.Kind == "dsh" && frame["method"] == "_capri/scheduleState" {
		driver.scheduleState(client, params)
		return
	}
	id := stdio.Text(params["sessionId"])
	if driver.Kind == "codex" {
		id = stdio.Text(params["threadId"])
		if frame["method"] == "thread/search/partial" {
			driver.codexSearchPartial(client, params)
			return
		}
		if id == "" && frame["method"] == "mcpServer/oauthLogin/completed" {
			id = driver.codexLoginOwner(client, params)
		}
		if id == "" && driver.codexStreamEvent(client, stdio.Text(frame["method"]), params) {
			return
		}
	}
	driver.mu.RLock()
	connection := driver.peers[id]
	driver.mu.RUnlock()
	if driver.Kind == "codex" && id != "" && connection == nil {
		switch frame["method"] {
		case "turn/started", "turn/completed", "thread/closed", "thread/status/changed":
			driver.codexChildChanged(client, id, stdio.Map(params["turn"]))
		}
	}
	if connection != nil && connection.client == client {
		if driver.Kind == "codex" {
			if connection.codexEvent(stdio.Text(frame["method"]), params, frame["id"]) {
				return
			}
		} else if connection.dshEvent(stdio.Text(frame["method"]), params, frame["id"]) {
			return
		}
	}
	if frame["id"] != nil {
		_ = client.Send(object{"jsonrpc": "2.0", "id": frame["id"], "error": object{"code": -32601, "message": "Unsupported request"}})
	}
}

func (connection *peer) reply(id any, result object) error {
	return connection.client.Send(object{"jsonrpc": "2.0", "id": id, "result": result})
}

func (connection *peer) ask(id any, req protocol.Interaction, reply func(protocol.Answer) error) {
	if id == nil {
		return
	}
	req.NativeID = fmt.Sprintf("%T:%v", id, id)
	connection.mu.Lock()
	budget := connection.dshBudget
	if budget != nil {
		budget.pause(req.NativeID)
	}
	connection.mu.Unlock()
	if budget == nil {
		connection.sink.Ask(req, reply)
		return
	}
	connection.sink.Ask(req, func(answer protocol.Answer) error {
		err := reply(answer)
		connection.mu.Lock()
		if connection.dshBudget == budget {
			budget.resume(req.NativeID)
		}
		connection.mu.Unlock()
		return err
	})
}

func (connection *peer) Done() <-chan struct{} { return connection.client.Done() }
func (connection *peer) AgentPID() int         { return connection.client.AgentPID() }

func (connection *peer) Close() {
	driver := connection.driver
	driver.start.Lock()
	defer driver.start.Unlock()
	driver.mu.Lock()
	if driver.peers[connection.id] != connection {
		driver.mu.Unlock()
		return
	}
	delete(driver.peers, connection.id)
	driver.mu.Unlock()
	connection.mu.Lock()
	if connection.dshBudget != nil {
		connection.dshBudget.cancel(context.Canceled)
	}
	connection.mu.Unlock()
	if driver.unused() {
		connection.client.Close()
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if driver.Kind == "codex" {
		connection.stopStreams(ctx)
		_, _ = call(connection.client, ctx, "thread/unsubscribe", object{"threadId": connection.id})
	} else {
		_, _ = call(connection.client, ctx, "session/close", object{"sessionId": connection.id})
	}
}

func (connection *peer) Start(ctx context.Context, prompt protocol.Prompt) error {
	if command, shell := prompt.ShellCommand(); shell {
		if command == "" || prompt.Behavior != "" {
			return protocol.ErrInvalid
		}
		if connection.driver.Kind == "codex" {
			// Native command executions publish the same item and turn events as a prompt.
			_, err := call(connection.client, ctx, "thread/shellCommand", object{"threadId": connection.id, "command": command})
			return err
		}
		return connection.beginDSH(ctx, prompt.ID, "_capri/shell", object{"command": command})
	}
	if connection.driver.Kind == "codex" {
		return connection.startCodex(ctx, prompt)
	}
	if prompt.Behavior != "" {
		return protocol.ErrUnsupported
	}
	return connection.startDSH(ctx, prompt)
}

func (connection *peer) Cancel(ctx context.Context) error {
	if connection.driver.Kind == "dsh" {
		return notify(connection.client, "session/cancel", object{"sessionId": connection.id})
	}
	if handled, err := connection.cancelCodexGoal(ctx); handled {
		return err
	}
	connection.mu.Lock()
	turn := connection.turn
	connection.mu.Unlock()
	if turn == "" {
		return nil
	}
	_, err := call(connection.client, ctx, "turn/interrupt", object{"threadId": connection.id, "turnId": turn})
	return err
}

func (connection *peer) Models(ctx context.Context) (capri.ModelCatalog, error) {
	if connection.driver.Kind == "codex" {
		return connection.codexModels(ctx)
	}
	return connection.dshCatalog(ctx)
}

func (connection *peer) SetModel(ctx context.Context, model, effort string) error {
	_, err := connection.SetModelOptions(ctx, capri.SetModelRequest{ModelID: model, ReasoningEffort: effort})
	return err
}

func (connection *peer) SetModelOptions(ctx context.Context, choice capri.SetModelRequest) (string, error) {
	if choice.ContextWindow != 0 || choice.Fast != nil && connection.driver.Kind != "codex" {
		return "", protocol.ErrUnsupported
	}
	if connection.driver.Kind == "dsh" {
		return "", connection.setDSHModel(ctx, choice.ModelID, choice.ReasoningEffort)
	}
	connection.mu.Lock()
	connection.model, connection.effort = choice.ModelID, choice.ReasoningEffort
	if choice.Fast != nil {
		connection.codex.fast = choice.Fast
	}
	connection.mu.Unlock()
	return "", nil
}
