package rpc

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// Only ephemeral output is retained. A stream ID belongs to one attached
// peer and one kind of native resource for the lifetime of this app-server.
type codexStreams struct {
	mu   sync.Mutex
	rows []*codexStream
}

type codexStream struct {
	id, kind, label string
	requestID       string
	closed          bool
	err             string
	output          []byte
	events          []object
	seq, size       int
	result          object
}

func (streams *codexStreams) start(kind, label string) (*codexStream, error) {
	streams.mu.Lock()
	defer streams.mu.Unlock()
	if kind == "realtime" && slices.ContainsFunc(streams.rows, func(row *codexStream) bool { return row.kind == kind && !row.closed }) {
		return nil, protocol.ErrBusy
	}
	if len(streams.rows) >= 24 {
		idx := slices.IndexFunc(streams.rows, func(row *codexStream) bool { return row.closed })
		if idx < 0 {
			return nil, errors.New("当前会话的流式操作过多，请先结束未使用的操作")
		}
		streams.rows = slices.Delete(streams.rows, idx, idx+1)
	}
	row := &codexStream{id: rand.Text(), kind: kind, label: label}
	streams.rows = append(streams.rows, row)
	return row, nil
}

func (streams *codexStreams) finish(row *codexStream, result object, err error) {
	streams.mu.Lock()
	defer streams.mu.Unlock()
	row.closed = true
	row.result = result
	if err != nil {
		row.err = err.Error()
	}
}

func (streams *codexStreams) get(input object, kinds ...string) (*codexStream, error) {
	streams.mu.Lock()
	defer streams.mu.Unlock()
	id := stdio.Text(input["streamId"])
	for _, row := range streams.rows {
		if row.id == id && slices.Contains(kinds, row.kind) && !row.closed {
			return row, nil
		}
	}
	return nil, protocol.ErrNotFound
}

func (streams *codexStreams) read(input object, kinds ...string) (any, error) {
	streams.mu.Lock()
	defer streams.mu.Unlock()
	id := stdio.Text(input["streamId"])
	rows := []object{}
	for i := len(streams.rows) - 1; i >= 0; i-- {
		row := streams.rows[i]
		if !slices.Contains(kinds, row.kind) || id != "" && row.id != id {
			continue
		}
		info := object{"streamId": row.id, "kind": row.kind, "label": row.label, "active": !row.closed}
		if id == "" {
			rows = append(rows, info)
			continue
		}
		if row.err != "" {
			info["error"] = row.err
		}
		if len(row.output) > 0 {
			info["output"] = string(row.output)
		}
		if row.result != nil {
			info["result"] = row.result
		}
		if len(row.events) > 0 {
			after := int(number(input["after"]))
			start := max(0, after-(row.seq-len(row.events)))
			info["events"] = slices.Clone(row.events[min(start, len(row.events)):])
			info["sequence"] = row.seq
		}
		return info, nil
	}
	if id != "" {
		return nil, protocol.ErrNotFound
	}
	return rows, nil
}

func (row *codexStream) handle() object { return object{"streamId": row.id, "kind": row.kind} }

const streamLimit = 512 << 10

func (row *codexStream) appendText(delta []byte) {
	row.output = append(row.output, delta...)
	if len(row.output) > streamLimit {
		row.output = slices.Clone(row.output[len(row.output)-streamLimit:])
	}
}

func (row *codexStream) appendEvent(method string, data object) {
	row.seq++
	entry := object{"seq": row.seq, "event": method, "data": data}
	raw, _ := json.Marshal(entry)
	if len(raw) > streamLimit {
		entry["data"] = object{"truncated": true}
		raw, _ = json.Marshal(entry)
	}
	row.size += len(raw)
	row.events = append(row.events, entry)
	for row.size > streamLimit || len(row.events) > 128 {
		first, _ := json.Marshal(row.events[0])
		row.size -= len(first)
		row.events[0] = nil
		row.events = row.events[1:]
	}
}

func (driver *Driver) codexStreamEvent(client *stdio.Client, method string, params object) bool {
	var key, kind string
	switch method {
	case "command/exec/outputDelta":
		key, kind = "processId", "command"
	case "process/outputDelta", "process/exited":
		key, kind = "processHandle", "process"
	case "thread/sample/textDelta":
		key, kind = "requestId", "sample"
	case "mcpServer/event/stream/notification":
		key, kind = "subscriptionId", "mcp"
	case "fs/changed":
		key, kind = "watchId", "watch"
	case "fuzzyFileSearch/sessionUpdated", "fuzzyFileSearch/sessionCompleted":
		key, kind = "sessionId", "fuzzy"
	default:
		return false
	}
	id := stdio.Text(params[key])
	if id == "" {
		return true
	}
	driver.mu.RLock()
	defer driver.mu.RUnlock()
	for _, p := range driver.peers {
		if p.client == client && p.streams.consume(method, kind, id, params) {
			break
		}
	}
	return true
}

func (streams *codexStreams) consume(method, kind, id string, params object) bool {
	streams.mu.Lock()
	defer streams.mu.Unlock()
	for _, row := range streams.rows {
		if row.kind != kind || row.closed || (row.id != id && row.requestID != id) {
			continue
		}
		switch method {
		case "process/exited":
			row.result = fields(params, "exitCode", "stdout", "stderr", "stdoutCapReached", "stderrCapReached")
			row.closed = true
		case "command/exec/outputDelta", "process/outputDelta":
			data, err := base64.StdEncoding.DecodeString(stdio.Text(params["deltaBase64"]))
			if err == nil {
				row.appendText(data)
			}
		case "thread/sample/textDelta":
			row.appendText([]byte(stdio.Text(params["delta"])))
		case "fuzzyFileSearch/sessionUpdated":
			row.result = fields(params, "query", "files")
		case "fuzzyFileSearch/sessionCompleted":
			row.appendEvent(method, object{})
		case "fs/changed":
			row.appendEvent(method, fields(params, "changedPaths"))
		case "mcpServer/event/stream/notification":
			row.appendEvent(method, fields(params, "notification"))
		}
		return true
	}
	return false
}

func (p *peer) realtimeEvent(method string, params object) {
	p.streams.mu.Lock()
	defer p.streams.mu.Unlock()
	for _, row := range p.streams.rows {
		if row.kind != "realtime" || row.closed {
			continue
		}
		row.appendEvent(strings.TrimPrefix(method, "thread/realtime/"), fields(params, "item", "itemId", "delta", "role", "text", "audio", "message", "reason", "version", "realtimeSessionId"))
		if method == "thread/realtime/closed" {
			row.closed = true
		}
		return
	}
}

func (p *peer) KeepAlive() bool {
	if p.driver.Kind == "dsh" {
		return p.resources.Load() || p.scheduled.Load()
	}
	if p.resources.Load() || p.waitingForLogin() {
		return true
	}
	p.streams.mu.Lock()
	defer p.streams.mu.Unlock()
	return slices.ContainsFunc(p.streams.rows, func(row *codexStream) bool { return !row.closed })
}

func (p *peer) stopStream(ctx context.Context, row *codexStream) (any, error) {
	var result object
	var err error
	switch row.kind {
	case "command":
		result, err = call(p.client, ctx, "command/exec/terminate", object{"processId": row.id})
	case "process":
		result, err = call(p.client, ctx, "process/kill", object{"processHandle": row.id})
	case "watch":
		result, err = call(p.client, ctx, "fs/unwatch", object{"watchId": row.id})
	case "fuzzy":
		result, err = call(p.client, ctx, "fuzzyFileSearch/sessionStop", object{"sessionId": row.id})
	case "sample":
		p.streams.mu.Lock()
		requestID := row.requestID
		p.streams.mu.Unlock()
		if requestID == "" {
			return nil, protocol.ErrBusy
		}
		result, err = call(p.client, ctx, "thread/sample/cancel", object{"requestId": requestID})
	case "mcp":
		result, err = call(p.client, ctx, "mcpServer/event/stream/stop", object{"subscriptionId": row.id})
	case "realtime":
		result, err = p.threadCall(ctx, "thread/realtime/stop", object{})
	default:
		return nil, protocol.ErrInvalid
	}
	if err == nil && row.kind != "command" && row.kind != "process" && row.kind != "sample" {
		p.streams.finish(row, result, nil)
	}
	return result, err
}

func (p *peer) stopStreams(ctx context.Context) {
	p.streams.mu.Lock()
	var open []*codexStream
	for _, row := range p.streams.rows {
		if !row.closed {
			open = append(open, row)
		}
	}
	p.streams.mu.Unlock()
	for _, row := range open {
		_, _ = p.stopStream(ctx, row)
	}
}
