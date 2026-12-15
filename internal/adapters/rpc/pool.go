package rpc

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/buildinfo"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type object = map[string]any

type Driver struct {
	Kind   string
	Bin    string
	Env    []string
	start  sync.Mutex
	mu     sync.RWMutex
	client *stdio.Client
	peers  map[string]*peer
	images bool
}

type peer struct {
	driver  *Driver
	client  *stdio.Client
	sink    protocol.Sink
	id      string
	mu      sync.Mutex
	model   string
	effort  string
	turn    string
	options []any
	images  bool
}

func (driver *Driver) Info() capri.RuntimeInfo {
	codex := driver.Kind == "codex"
	name := "DeepSeek Harness"
	if codex {
		name = "Codex"
	}
	return capri.RuntimeInfo{ID: driver.Kind, Name: name, Available: driver.Bin != "", Capabilities: map[string]bool{
		capri.ModelCatalogCap: true, capri.ClientResponseCap: true, capri.FileReferences: true, capri.SessionInfo: true, capri.SessionStats: true,
		capri.ModelSwitch: true, capri.ReasoningEffort: true, capri.Permissions: true, capri.Images: true, capri.ImageHandshake: !codex, capri.ContextUsageCap: !codex, capri.InteractiveQuestions: codex,
	}}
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
			driver.client = nil
		default:
			return driver.client, nil
		}
	}
	args := []string{"--profile", "acp"}
	initialize := object{"protocolVersion": 1, "clientCapabilities": object{}}
	if driver.Kind == "codex" {
		args = []string{"app-server"}
		initialize = object{"clientInfo": object{"name": "capri", "title": "Capri", "version": buildinfo.EffectiveVersion()}}
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return nil, err
	}
	client, err := stdio.Spawn(driver.Bin, home, driver.Env, args, driver.receive)
	if err != nil {
		return nil, err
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
		return nil, err
	}
	driver.mu.Lock()
	driver.client = client
	driver.images = stdio.Map(stdio.Map(reply["agentCapabilities"])["promptCapabilities"])["image"] == true
	driver.peers = map[string]*peer{}
	driver.mu.Unlock()
	return client, nil
}

func (driver *Driver) Open(ctx context.Context, record protocol.OpenOptions, sink protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	driver.start.Lock()
	defer driver.start.Unlock()
	client, err := driver.connect(ctx)
	if err != nil {
		return nil, protocol.OpenResult{}, err
	}
	connection := &peer{driver: driver, client: client, sink: sink, id: record.NativeID, model: record.Model, effort: record.Effort, images: driver.images}
	if driver.Kind == "codex" {
		err = connection.openCodex(ctx, record.Cwd)
	} else {
		err = connection.openDSH(ctx, record.Cwd)
	}
	if err == nil && (connection.id == "" || record.NativeID != "" && record.NativeID != connection.id) {
		err = errors.New("Agent 返回的原生会话 ID 不匹配")
	}
	if err != nil {
		if len(driver.peers) == 0 {
			client.Close()
		}
		return nil, protocol.OpenResult{}, err
	}
	result := protocol.OpenResult{NativeID: connection.id, Model: connection.model, Effort: connection.effort}
	driver.mu.Lock()
	defer driver.mu.Unlock()
	if driver.peers[connection.id] != nil {
		return nil, protocol.OpenResult{}, errors.New("原生会话已打开")
	}
	driver.peers[connection.id] = connection
	return connection, result, nil
}

func (driver *Driver) receive(client *stdio.Client, frame object) {
	params := stdio.Map(frame["params"])
	id := stdio.Text(params["sessionId"])
	if driver.Kind == "codex" {
		id = stdio.Text(params["threadId"])
	}
	driver.mu.RLock()
	connection := driver.peers[id]
	driver.mu.RUnlock()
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
	connection.sink.Ask(req, reply)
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
	last := len(driver.peers) == 0
	driver.mu.Unlock()
	if last {
		connection.client.Close()
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if driver.Kind == "codex" {
		_, _ = call(connection.client, ctx, "thread/unsubscribe", object{"threadId": connection.id})
	} else {
		_, _ = call(connection.client, ctx, "session/close", object{"sessionId": connection.id})
	}
}

func (connection *peer) Start(ctx context.Context, prompt protocol.Prompt) error {
	if prompt.Behavior != "" {
		return protocol.ErrUnsupported
	}
	if connection.driver.Kind == "codex" {
		return connection.startCodex(ctx, prompt)
	}
	return connection.startDSH(prompt)
}

func (connection *peer) Cancel(ctx context.Context) error {
	if connection.driver.Kind == "dsh" {
		return notify(connection.client, "session/cancel", object{"sessionId": connection.id})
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
	return connection.dshModels(), nil
}

func (connection *peer) SetModel(ctx context.Context, model, effort string) error {
	if connection.driver.Kind == "dsh" {
		return connection.setDSHModel(ctx, model, effort)
	}
	connection.mu.Lock()
	connection.model, connection.effort = model, effort
	connection.mu.Unlock()
	return nil
}
