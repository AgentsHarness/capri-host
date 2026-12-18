package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Run commands over the same Pi RPC peer as the conversation. No requests
// leave loopback, and the real user's configuration is never loaded.
type piControls struct {
	t       *testing.T
	ctx     context.Context
	host    *Manager
	target  capri.Target
	actions map[string]protocol.Extension
}

func openPiControls(t *testing.T, handler http.HandlerFunc) *piControls {
	t.Helper()
	bin := os.Getenv("CAPRI_TEST_PI_BIN")
	if bin == "" {
		t.Skip("set CAPRI_TEST_PI_BIN to the Pi executable")
	}
	dir := t.TempDir()
	agent, native := filepath.Join(dir, "agent"), filepath.Join(dir, "native")
	mock := httptest.NewServer(handler)
	t.Cleanup(mock.Close)
	if err := os.MkdirAll(agent, 0700); err != nil {
		t.Fatal(err)
	}
	settings := `{"defaultProvider":"offline-test","defaultModel":"alpha"}`
	models := `{"providers":{"offline-test":{"baseUrl":"` + mock.URL + `/v1","api":"openai-completions","apiKey":"fixture","models":[{"id":"alpha","contextWindow":64000},{"id":"beta","contextWindow":32000}]}}}`
	for file, contents := range map[string]string{"settings.json": settings, "models.json": models} {
		if err := os.WriteFile(filepath.Join(agent, file), []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	driver := isolatedPi(t, bin, dir, agent, native)
	host := New(Config{Dir: dir, Preferred: "pi"}, driver)
	t.Cleanup(host.Shutdown)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	id := createForTest(t, host, "pi", dir)
	actions := map[string]protocol.Extension{}
	for _, action := range host.SessionExtensions() {
		actions[action.Name] = action
	}
	return &piControls{t, ctx, host, capri.Target{SessionID: id, Cwd: dir}, actions}
}

func (p *piControls) run(name, body string) (any, error) {
	p.t.Helper()
	action, ok := p.actions[name]
	if !ok {
		p.t.Fatalf("missing Pi operation %s", name)
	}
	return p.host.RunSessionExtension(p.ctx, p.target, "pi", action, json.RawMessage(body))
}

func (p *piControls) call(name, body string) any {
	p.t.Helper()
	value, err := p.run(name, body)
	if err != nil {
		p.t.Fatalf("%s %s: %v", name, body, err)
	}
	return value
}

func piReply(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	fmt.Fprint(w, `data: {"id":"fixture","object":"chat.completion.chunk","created":1700000000,"model":"alpha","choices":[{"index":0,"delta":{"role":"assistant","content":"local answer"},"finish_reason":null}]}`+"\n\n")
	fmt.Fprint(w, `data: {"id":"fixture","object":"chat.completion.chunk","created":1700000000,"model":"alpha","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
}

func TestPiNativeBatchedFollowUps(t *testing.T) {
	requests := make(chan string, 8)
	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	p := openPiControls(t, func(w http.ResponseWriter, r *http.Request) {
		input, _ := io.ReadAll(r.Body)
		requests <- string(input)
		select {
		case <-gate:
			piReply(w)
		case <-r.Context().Done():
		}
	})
	id := p.target.SessionID
	p.call("session/manage", `{"action":"followup","mode":"all"}`)
	sendForTest(t, p.host, id, "first-request")
	select {
	case <-p.ctx.Done():
		t.Fatal("no initial model request")
	case <-requests:
	}
	// A cleared batch must disappear from Pi's queue as well as the UI.
	sendForTest(t, p.host, id, "discard-me")
	if err := p.host.ControlQueue(p.ctx, id, protocol.QueueCommand{Action: "clear"}); err != nil {
		t.Fatal(err)
	}
	sendForTest(t, p.host, id, "batch-alpha")
	sendForTest(t, p.host, id, "batch-beta")
	rows := p.host.QueueStatus(id)["entries"].([]any)
	if len(rows) != 2 || rows[0].(map[string]any)["submitted"] != true || rows[1].(map[string]any)["editable"] != false {
		t.Fatalf("not queued in Pi: %v", rows)
	}
	if err := p.host.ControlQueue(p.ctx, id, protocol.QueueCommand{Action: "remove", ID: "batch-alpha"}); !errors.Is(err, protocol.ErrUnsupported) {
		t.Fatal(err)
	}
	release()
	select {
	case <-p.ctx.Done():
		t.Fatal("follow-ups not delivered")
	case req := <-requests:
		if strings.Contains(req, "discard-me") || strings.Count(req, "batch-alpha") != 1 || strings.Count(req, "batch-beta") != 1 || strings.Index(req, "batch-alpha") > strings.Index(req, "batch-beta") {
			t.Fatalf("not delivered together: %.1200s", req)
		}
	}
	waitQueueIdle(t, p.host, id)
	if len(requests) != 0 || len(p.host.QueueStatus(id)["entries"].([]any)) != 0 {
		t.Fatal("duplicate request or stale queue")
	}
	page, err := p.host.SessionUpdates(p.ctx, id, p.target.Cwd)
	data, _ := json.Marshal(page.Updates)
	if err != nil || strings.Count(string(data), "batch-alpha") != 1 || strings.Count(string(data), "batch-beta") != 1 || strings.Contains(string(data), "discard-me") {
		t.Fatalf("bad session transcript: %v %.1600s", err, data)
	}
	p.call("session/manage", `{"action":"followup","mode":"one-at-a-time"}`)
}

const localPiMcp = `import { createInterface } from 'node:readline'
for await (const line of createInterface({ input: process.stdin })) {
  const { method, params, id } = JSON.parse(line)
  if (id == null) continue
  const result = {
    initialize: { protocolVersion: params?.protocolVersion, capabilities: { tools: {}, resources: {} }, serverInfo: { name: 'local', version: '1' } },
    'tools/list': { tools: [{ name: 'echo-test', description: 'Local echo', inputSchema: { type: 'object', properties: { text: { type: 'string' } } } }] },
    'tools/call': { content: [{ type: 'text', text: 'result: ' + params?.arguments?.text }] },
    'resources/list': { resources: [{ uri: 'fixture://readme', name: 'fixture' }] },
    'resources/templates/list': { resourceTemplates: [{ name: 'template', uriTemplate: 'fixture:///{id}' }] },
    'resources/read': { contents: [{ uri: params?.uri, text: 'resource data' }] },
  }[method]
  console.log(JSON.stringify({ id, jsonrpc: '2.0', result: result ?? {} }))
}`

func TestPiNativeExtensionDisplay(t *testing.T) {
	p := openPiControls(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("UI operations should not reach the model")
		piReply(w)
	})
	dir := filepath.Join(p.target.Cwd, "agent", "extensions")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	const example = `export default function (pi) {
  pi.on('session_start', (_, ctx) => {
    ctx.ui.setTitle('fixture-title')
    ctx.ui.setEditorText('fixture-draft')
    ctx.ui.setStatus('mode', 'old-status')
    ctx.ui.setStatus('mode', 'fixture-status')
    ctx.ui.setWidget('hidden', ['removed-widget'])
    ctx.ui.setWidget('hidden', undefined)
    ctx.ui.setWidget('result', ['widget-line'], { placement: 'belowEditor' })
    ctx.ui.notify('fixture-notification', 'info')
  })
}`
	if err := os.WriteFile(filepath.Join(dir, "display.ts"), []byte(example), 0600); err != nil {
		t.Fatal(err)
	}
	p.call("packages/manage", `{"action":"reload"}`)
	raw, err := json.Marshal(p.call("session/read", `{"action":"ui"}`))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"fixture-title", "fixture-draft", "fixture-status", "widget-line", "belowEditor", "fixture-notification"} {
		if !strings.Contains(string(raw), want) {
			t.Fatalf("missing %s: %s", want, raw)
		}
	}
	if strings.Contains(string(raw), "old-status") || strings.Contains(string(raw), "removed-widget") || strings.Contains(string(raw), "capri-control-") {
		t.Fatalf("stale or private extension state: %s", raw)
	}
	if err := os.Remove(filepath.Join(dir, "display.ts")); err != nil {
		t.Fatal(err)
	}
	p.call("packages/manage", `{"action":"reload"}`)
	raw, err = json.Marshal(p.call("session/read", `{"action":"ui"}`))
	if err != nil {
		t.Fatal(err)
	}
	for _, old := range []string{"fixture-title", "fixture-draft", "fixture-status", "widget-line"} {
		if strings.Contains(string(raw), old) {
			t.Fatalf("unloaded extension still controls the UI: %s", raw)
		}
	}
}

func TestPiNativeLocalPackagePaths(t *testing.T) {
	p := openPiControls(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("local packages should not reach the model")
		piReply(w)
	})
	path := filepath.Join(p.target.Cwd, "local-extension")
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string]string{
		"package.json": `{"name":"local-extension","pi":{"extensions":["./index.ts","./second.ts"]}}`,
		"index.ts":     "export default function () {}",
		"second.ts":    "export default function () {}",
	} {
		if err := os.WriteFile(filepath.Join(path, name), []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	change := func(action, source string) {
		t.Helper()
		p.call("packages/manage", fmt.Sprintf(`{"action":%q,"source":%q}`, action, source))
	}
	list := func() []any { return p.call("packages/read", `{"action":"list"}`).([]any) }
	change("install", path)
	rows := list()
	if len(rows) != 1 {
		t.Fatalf("missing local package: %v", rows)
	}
	// Pi lists local paths relative to the settings directory but accepts
	// update and remove arguments relative to the conversation directory.
	source := rows[0].(map[string]any)["source"].(string)
	change("update", source)
	change("update", path)
	for _, enabled := range []bool{false, true} {
		file := filepath.Join(path, "index.ts")
		p.call("packages/manage", fmt.Sprintf(`{"action":"toggle","kind":"extensions","path":%q,"enabled":%t}`, file, enabled))
		items := p.call("packages/read", `{"action":"inventory","kind":"extensions"}`).([]any)
		var found, sibling bool
		for _, item := range items {
			row := item.(map[string]any)
			if row["path"] == file {
				found = row["enabled"] == enabled
			}
			if row["path"] == filepath.Join(path, "second.ts") {
				sibling = row["enabled"] == true
			}
		}
		if !found || !sibling {
			t.Fatalf("expected enabled=%t for %s: %v", enabled, file, items)
		}
	}
	change("remove", source)
	if remaining := list(); len(remaining) != 0 {
		t.Fatalf("package is still configured: %v", remaining)
	}
}

func TestPiNativeManagement(t *testing.T) {
	requests := make(chan struct{}, 8)
	p := openPiControls(t, func(w http.ResponseWriter, r *http.Request) { requests <- struct{}{}; piReply(w) })
	dir, id := p.target.Cwd, p.target.SessionID
	file := filepath.Join(dir, "local.mjs")
	if err := os.WriteFile(file, []byte(localPiMcp), 0600); err != nil {
		t.Fatal(err)
	}
	sendForTest(t, p.host, id, "initial-message")
	waitQueueIdle(t, p.host, id)
	p.call("mcp/manage", fmt.Sprintf(`{"action":"add","name":"local-demo","command":"node","args":[%q]}`, file))
	check := func(route, body, want string) {
		t.Helper()
		raw, err := json.Marshal(p.call(route, body))
		if err != nil || !strings.Contains(string(raw), want) {
			t.Fatalf("%s: want %s, got %.500s %v", route, want, raw, err)
		}
	}
	check("mcp/list", `{}`, `"status":"connected"`)
	call := `{"server":"local-demo","tool":"echo-test","args":{"text":"private-tool-input"}}`
	check("mcp/call", call, "result: private-tool-input")
	check("mcp/read-resource", `{"action":"templates","server":"local-demo"}`, "fixture:///{id}")
	check("mcp/read-resource", `{"server":"local-demo","uri":"fixture://readme"}`, "resource data")
	p.call("mcp/manage", `{"action":"toggleTool","name":"local-demo","tool":"echo-test","enabled":false}`)
	check("mcp/list", `{}`, `"enabled":false`)
	if _, err := p.run("mcp/call", call); err == nil {
		t.Fatal("hidden MCP tool was callable")
	}
	p.call("mcp/manage", `{"action":"toggleTool","name":"local-demo","tool":"echo-test","enabled":true}`)
	check("mcp/call", call, "result: private-tool-input")
	p.call("mcp/manage", `{"action":"remove","name":"local-demo"}`)
	if rows := p.call("mcp/list", `{}`).([]any); len(rows) != 0 {
		t.Fatal(rows)
	}
	current, _ := p.host.lookup(id)
	current.mu.Lock()
	before := current.peer
	current.mu.Unlock()
	check("session/manage", `{"action":"cycleModel"}`, "offline-test/beta")
	if _, err := p.host.RuntimeModels(p.ctx, "pi", id); err != nil {
		t.Fatal(err)
	}
	current.mu.Lock()
	replaced := current.peer != before
	current.mu.Unlock()
	if replaced {
		t.Fatal("cycling the model restarted Pi and lost session-local state")
	}
	check("session/manage", `{"action":"steering","mode":"all"}`, `"steeringMode":"all"`)
	check("session/manage", `{"action":"compaction","enabled":false}`, `"autoCompactionEnabled":false`)
	for _, body := range []string{`{"action":"messages","offset":-1}`, `{"action":"messages","limit":1.5}`} {
		if _, err := p.run("session/read", body); !errors.Is(err, protocol.ErrInvalid) {
			t.Fatalf("invalid pagination accepted: %s %v", body, err)
		}
	}
	first := p.call("session/read", `{"action":"messages","limit":1}`).(map[string]any)
	total := first["total"].(int)
	if total < 2 || len(first["messages"].([]any)) != 1 {
		t.Fatalf("pagination lost the full count: %v", first)
	}
	check("session/read", fmt.Sprintf(`{"action":"messages","offset":%d,"limit":1}`, total-1), "local answer")
	data := p.call("session/manage", `{"action":"jsonl"}`).(string)
	if len(requests) != 1 || strings.Contains(data, "capri-control-") || strings.Contains(data, "private-tool-input") {
		t.Fatal("management reached model or persisted transcript")
	}
	archive := filepath.Join(dir, "branch.jsonl")
	importBody := fmt.Sprintf(`{"action":"import","path":%q}`, archive)
	if err := os.WriteFile(archive, []byte(data+"\n{broken"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := p.run("session/import", importBody); err == nil {
		t.Fatal("imported a truncated file")
	}
	if err := os.WriteFile(archive, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	child := p.call("session/import", importBody).(capri.BranchResult)
	page, err := p.host.SessionUpdates(p.ctx, child.SessionID, dir)
	if err != nil || child.SessionID == id || len(page.PromptPreviews) != 1 || page.PromptPreviews[0] != "initial-message" {
		t.Fatalf("imported branch %+v: %v %v", child, page.PromptPreviews, err)
	}
}
