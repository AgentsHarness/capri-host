package pi

import (
	"context"
	"crypto/rand"
	"embed"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

//go:embed extension/*
var files embed.FS

func controlExtension() (string, func(), error) {
	dir, err := os.MkdirTemp("", "capri-pi-*")
	if err != nil {
		return "", nil, err
	}
	remove := func() { _ = os.RemoveAll(dir) }
	entries, err := files.ReadDir("extension")
	if err != nil {
		remove()
		return "", nil, err
	}
	for _, item := range entries {
		data, err := files.ReadFile("extension/" + item.Name())
		if err == nil {
			err = os.WriteFile(filepath.Join(dir, item.Name()), data, 0600)
		}
		if err != nil {
			remove()
			return "", nil, err
		}
	}
	return filepath.Join(dir, "control.ts"), remove, nil
}

const commandPrefix = "capri-control-"

type controlCall struct {
	key    string
	input  string
	output string
}

type controller struct {
	mu     sync.Mutex
	name   string
	active *controlCall
	mcp    *object
}

// Only an opaque correlation key travels in Pi's command channel. The
// extension fetches the request via a private UI exchange, so arguments and
// credentials never become model input, even if the extension failed to load.
func (p *peer) invoke(ctx context.Context, route string, input object) (any, error) {
	data, err := json.Marshal(object{"route": route, "input": input, "sessionId": p.nativeID})
	if err != nil {
		return nil, err
	}
	ctrl := &p.control
	ctrl.mu.Lock()
	name := ctrl.name
	if name == "" || ctrl.active != nil {
		ctrl.mu.Unlock()
		if name == "" {
			return nil, errors.New("当前 Pi 未加载 Capri 管理扩展，请检查 Pi 版本和扩展设置")
		}
		return nil, protocol.ErrBusy
	}
	nonce := rand.Text()
	pending := &controlCall{key: name + ":" + nonce, input: string(data)}
	ctrl.active = pending
	ctrl.mu.Unlock()
	result, err := p.Call(ctx, object{"type": "prompt", "message": "/" + name + " " + nonce})
	ctrl.mu.Lock()
	ctrl.active = nil
	reply := pending.output
	ctrl.mu.Unlock()
	if err != nil {
		return nil, err
	}
	var response struct {
		SessionID string
		Route     string
		Error     string
		Value     any
	}
	if result["disposition"] != "handled" || json.Unmarshal([]byte(reply), &response) != nil || response.SessionID != p.nativeID || response.Route != route {
		return nil, protocol.ErrConflict
	}
	if response.Error != "" {
		return nil, &protocol.RPCError{Msg: stdio.RedactText(response.Error)}
	}
	return response.Value, nil
}

func (p *peer) receiveControl(client *stdio.Client, frame object) bool {
	ctrl := &p.control
	method := stdio.Text(frame["method"])
	if method == "notify" {
		ctrl.mu.Lock()
		defer ctrl.mu.Unlock()
		if ctrl.mcp == nil {
			return false
		}
		handled := false
		for _, line := range strings.Split(stdio.Text(frame["message"]), "\n") {
			server, state, ok := strings.Cut(line, ": ")
			if !ok || server == "" || strings.ContainsAny(server, " /\t") {
				continue
			}
			state, _, _ = strings.Cut(state, ",")
			state, _, _ = strings.Cut(state, " (")
			switch state {
			case "connected", "disabled", "starting", "connecting", "disconnected", "failed":
				(*ctrl.mcp)[server] = state
			case "needs sign-in":
				(*ctrl.mcp)[server] = "authenticationRequired"
			default:
				continue
			}
			handled = true
		}
		return handled || strings.HasPrefix(stdio.Text(frame["message"]), "No MCP servers configured.")
	}
	if method != "input" && method != "setStatus" {
		return false
	}
	key := stdio.Text(frame["statusKey"])
	if method == "input" {
		key = stdio.Text(frame["title"])
	}
	if !strings.HasPrefix(key, commandPrefix) {
		return false
	}
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	if key == commandPrefix+"ready" && method == "setStatus" {
		name := stdio.Text(frame["statusText"])
		if strings.HasPrefix(name, commandPrefix) && !strings.ContainsAny(name, " /\t\n\r") {
			ctrl.name = name
		} else {
			ctrl.name = ""
			// Our session_shutdown runs before replacement extensions publish
			// their UI. Reset here, not after reload returns, to keep new values.
			p.display.reset()
		}
		return true
	}
	call := ctrl.active
	if method == "input" {
		answer := object{"type": "extension_ui_response", "id": frame["id"]}
		if call != nil && key == call.key && call.input != "" {
			answer["value"] = call.input
			call.input = ""
		} else {
			answer["cancelled"] = true
		}
		// A large request can exceed the pipe buffer. Keep the reader free
		// to drain a concurrently streaming assistant response.
		go func() { _ = client.Send(answer) }()
	} else if call != nil && key == call.key && call.input == "" {
		call.output = stdio.Text(frame["statusText"])
	}
	return true
}

// Pi's non-blocking UI operations have replacement and removal semantics.
// A snapshot is scoped to a live peer and never written to native history.
type display struct {
	mu      sync.Mutex
	status  map[string]string
	widgets map[string]object
	title   string
	editor  string
	notices []object
}

func (ui *display) reset() {
	ui.mu.Lock()
	defer ui.mu.Unlock()
	ui.status, ui.widgets = nil, nil
	ui.title, ui.editor = "", ""
}

func (ui *display) update(frame object) bool {
	ui.mu.Lock()
	defer ui.mu.Unlock()
	switch frame["method"] {
	case "setTitle":
		ui.title = stdio.Text(frame["title"])
	case "setEditorText", "set_editor_text":
		ui.editor = stdio.Text(frame["text"])
	case "setStatus":
		key, value := stdio.Text(frame["statusKey"]), stdio.Text(frame["statusText"])
		if ui.status == nil {
			ui.status = map[string]string{}
		}
		if value == "" {
			delete(ui.status, key)
		} else if len(ui.status) < 100 || ui.status[key] != "" {
			ui.status[key] = value
		}
	case "setWidget":
		key := stdio.Text(frame["widgetKey"])
		if ui.widgets == nil {
			ui.widgets = map[string]object{}
		}
		if lines := stdio.List(frame["widgetLines"]); lines == nil {
			delete(ui.widgets, key)
		} else if len(ui.widgets) < 100 || ui.widgets[key] != nil {
			ui.widgets[key] = object{"lines": lines, "placement": frame["widgetPlacement"]}
		}
	case "notify":
		ui.notices = append(ui.notices, object{"message": frame["message"], "kind": frame["notifyType"]})
		if len(ui.notices) > 50 {
			ui.notices = ui.notices[len(ui.notices)-50:]
		}
		return false
	default:
		return false
	}
	return true
}

func (ui *display) snapshot() object {
	ui.mu.Lock()
	defer ui.mu.Unlock()
	statuses := make(object, len(ui.status))
	widgets := make(object, len(ui.widgets))
	for k, v := range ui.status {
		statuses[k] = v
	}
	for k, v := range ui.widgets {
		widgets[k] = v
	}
	return object{"status": statuses, "widgets": widgets, "title": ui.title, "editor": ui.editor, "notices": append([]object{}, ui.notices...)}
}
