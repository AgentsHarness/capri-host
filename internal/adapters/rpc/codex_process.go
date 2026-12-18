package rpc

import (
	"context"
	"encoding/base64"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func (p *peer) codexProcesses(_ context.Context, input object) (any, error) {
	return p.streams.read(input, "process", "command")
}

// command/exec and thread/sample complete asynchronously. Detach the result
// wait from the short HTTP request, while native cancellation and process exit
// both release the app-server waiter.
func (p *peer) startCodexStream(ctx context.Context, row *codexStream, method string, params object) (any, error) {
	frame := object{"jsonrpc": "2.0", "method": method, "params": params}
	wait, err := p.client.BeginTrackedCall(ctx, frame, func(id string) {
		p.streams.mu.Lock()
		row.requestID = id
		p.streams.mu.Unlock()
	})
	if err != nil {
		p.streams.finish(row, nil, err)
		return nil, err
	}
	go func() {
		result, err := wait(context.Background())
		p.streams.finish(row, result, err)
	}()
	return row.handle(), nil
}

func terminalSize(input object) (object, error) {
	cols, rows := number(input["cols"]), number(input["rows"])
	if cols == 0 && rows == 0 {
		return nil, nil
	}
	if cols < 1 || rows < 1 || cols > 65535 || rows > 65535 {
		return nil, protocol.ErrInvalid
	}
	return object{"cols": cols, "rows": rows}, nil
}

func (p *peer) startCodexProcess(ctx context.Context, input object) (any, error) {
	kind := actionName(input)
	command := stdio.List(input["command"])
	if len(command) == 0 || stdio.Text(command[0]) == "" || kind != "command" && kind != "process" {
		return nil, protocol.ErrInvalid
	}
	for _, arg := range command {
		if _, ok := arg.(string); !ok {
			return nil, protocol.ErrInvalid
		}
	}
	params := fields(input, "command", "tty", "timeoutMs", "env")
	params["cwd"] = p.cwd
	params["streamStdoutStderr"], params["streamStdin"] = true, true
	params["outputBytesCap"] = streamLimit
	size, err := terminalSize(input)
	if err != nil {
		return nil, err
	}
	if size != nil && params["tty"] == true {
		params["size"] = size
	}
	row, err := p.streams.start(kind, stdio.Text(command[0]))
	if err != nil {
		return nil, err
	}
	if kind == "command" {
		p.mu.Lock()
		policy := object{}
		codexTurnPolicy(policy, p.permission)
		p.mu.Unlock()
		params["sandboxPolicy"] = policy["sandboxPolicy"]
		params["processId"] = row.id
		return p.startCodexStream(ctx, row, "command/exec", params)
	}
	params["processHandle"] = row.id
	if _, err = call(p.client, ctx, "process/spawn", params); err != nil {
		p.streams.finish(row, nil, err)
		return nil, err
	}
	return row.handle(), nil
}

func (p *peer) controlCodexProcess(ctx context.Context, input object) (any, error) {
	row, err := p.streams.get(input, "process", "command")
	if err != nil {
		return nil, err
	}
	params := object{"processHandle": row.id}
	write, resize := "process/writeStdin", "process/resizePty"
	if row.kind == "command" {
		params = object{"processId": row.id}
		write, resize = "command/exec/write", "command/exec/resize"
	}
	switch actionName(input) {
	case "kill":
		return p.stopStream(ctx, row)
	case "input":
		text := stdio.Text(input["text"])
		if input["newline"] == true {
			text += "\n"
		}
		if text != "" {
			params["deltaBase64"] = base64.StdEncoding.EncodeToString([]byte(text))
		}
		params["closeStdin"] = input["closeStdin"] == true
		if text == "" && params["closeStdin"] != true {
			return nil, protocol.ErrInvalid
		}
		_, err = call(p.client, ctx, write, params)
	case "resize":
		size, e := terminalSize(input)
		if e != nil || size == nil {
			return nil, protocol.ErrInvalid
		}
		params["size"] = size
		_, err = call(p.client, ctx, resize, params)
	default:
		return nil, protocol.ErrInvalid
	}
	if err != nil {
		return nil, err
	}
	return row.handle(), nil
}

func (p *peer) codexSample(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "cancel":
		row, err := p.streams.get(input, "sample")
		if err != nil {
			return nil, err
		}
		return p.stopStream(ctx, row)
	case "start":
		params := fields(input, "expectedTurnId", "prompt", "model", "effort", "disableMcp", "allowInProgressTurn", "interruptOnCancel")
		if strings.TrimSpace(stdio.Text(params["prompt"])) == "" {
			return nil, protocol.ErrInvalid
		}
		if stdio.Text(params["expectedTurnId"]) == "" {
			response, err := p.codexHistoryPage(ctx, "thread/turns/list", object{"sortDirection": "desc", "limit": 1, "itemsView": "notLoaded"})
			if err != nil {
				return nil, err
			}
			turns := stdio.List(response["data"])
			if len(turns) == 0 {
				return nil, protocol.ErrNotFound
			}
			params["expectedTurnId"] = stdio.Map(turns[0])["id"]
		}
		row, err := p.streams.start("sample", stdio.Text(params["expectedTurnId"]))
		if err != nil {
			return nil, err
		}
		params["threadId"], params["stream"] = p.id, true
		return p.startCodexStream(ctx, row, "thread/sample", params)
	}
	return nil, protocol.ErrInvalid
}

func (p *peer) codexMcpEvents(_ context.Context, input object) (any, error) {
	return p.streams.read(input, "mcp")
}

func (p *peer) controlCodexMcpStream(ctx context.Context, input object) (any, error) {
	switch actionName(input) {
	case "stop":
		row, err := p.streams.get(input, "mcp")
		if err != nil {
			return nil, err
		}
		return p.stopStream(ctx, row)
	case "start":
		params, err := p.mcpParams(ctx, input, "")
		if err != nil {
			return nil, err
		}
		name := strings.TrimSpace(stdio.Text(input["name"]))
		if name == "" {
			return nil, protocol.ErrInvalid
		}
		row, err := p.streams.start("mcp", name)
		if err != nil {
			return nil, err
		}
		params["name"], params["subscriptionId"] = name, row.id
		params["arguments"] = input["arguments"]
		if params["arguments"] == nil {
			params["arguments"] = object{}
		}
		if _, err := call(p.client, ctx, "mcpServer/event/stream/start", params); err != nil {
			p.streams.finish(row, nil, err)
			return nil, err
		}
		return row.handle(), nil
	}
	return nil, protocol.ErrInvalid
}
