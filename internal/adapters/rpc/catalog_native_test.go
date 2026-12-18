package rpc_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Local stdio MCP peer for both CLIs. No external services or credentials.
const catalogFixtureServer = `
const lines = require('node:readline').createInterface({ input: process.stdin })
let pendingCall
lines.on('line', line => {
  const { method, id, params, result:answer } = JSON.parse(line)
  if (id == null) return
  if (id === 'form-request') {
    const text = answer?.action === 'accept' ? 'count-' + answer.content.count : 'declined'
    console.log(JSON.stringify({jsonrpc:'2.0', id:pendingCall, result:{content:[{type:'text',text}]}}))
    return
  }
  let result = {}
  switch (method) {
    case 'initialize': result = { protocolVersion: params.protocolVersion, capabilities: { tools: {}, resources: {} }, serverInfo: { name:'fixture', version:'1' } }; break
    case 'tools/list': result = { tools: [{ name:'echo', description:'Loopback fixture', inputSchema:{type:'object', properties:{value:{type:'string'}}} }] }; break
    case 'tools/call':
      if (params.arguments.value === 'form') {
        pendingCall = id
        const requestedSchema = {type:'object', required:['count'], properties:{count:{type:'integer', minimum:1, maximum:5}}}
        console.log(JSON.stringify({jsonrpc:'2.0', id:'form-request', method:'elicitation/create', params:{mode:'form',message:'Amount',requestedSchema}}))
        return
      }
      result = { content: [{ type:'text', text:'confirmed-' + params.arguments.value }] }; break
    case 'resources/list': result = { resources: [{name:'Greeting', uri:'fixture://hello'}] }; break
    case 'resources/templates/list': result = { resourceTemplates: [{name:'Template', uriTemplate:'fixture://file/{id}'}] }; break
    case 'resources/read': result = { contents:[{ uri:params.uri, text:'A local greeting' }] }; break
  }
  console.log(JSON.stringify({jsonrpc:'2.0', id, result}))
})
`

// A DSH plugin records two runs, including an unfinished one with the same
// display name. Only the selected session's public run metadata may leave ACP.
const catalogFixturePlugin = `
export const name = 'catalog-workflows'
export const inject = ['agents']
export function apply(ctx) {
  ctx.on('agent/created', ({ agent }) => {
    const append = (event, data) => agent.session.append('tool-workflow/' + event, data)
    append('run-start', { runId: 'run-a', name: 'Audit' })
    append('agent-start', { runId: 'run-a', seq: 1, label: 'reviewer', childId: 'private-child', phase: 'analysis' })
    append('agent-end', { runId: 'run-a', seq: 1, outcome: 'completed' })
    append('run-end', { runId: 'run-a', stopReason: 'completed' })
    append('run-start', { runId: 'run-b', name: 'Audit' })
  })
}
`

func TestNativeRuntimeCatalogs(t *testing.T) {
	for _, kind := range []string{"codex", "dsh"} {
		t.Run(kind, func(t *testing.T) {
			driver, dir := nativeRPCDriver(t, kind)
			ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
			defer cancel()
			script := filepath.Join(dir, "server.cjs")
			if err := os.WriteFile(script, []byte(catalogFixtureServer), 0600); err != nil {
				t.Fatal(err)
			}
			var config string
			var extra string
			if kind == "codex" {
				config = "config.toml"
				hooks := `{"hooks":{"Stop":[{"hooks":[{"type":"command","command":"echo fixture-handler"}]}]}}`
				if err := os.WriteFile(filepath.Join(dir, "hooks.json"), []byte(hooks), 0600); err != nil {
					t.Fatal(err)
				}
				extra = fmt.Sprintf("\n[mcp_servers.fixture]\ncommand=\"node\"\nargs=[%q]\n", script)
			} else {
				config = "cordis.patch.yml"
				if err := os.WriteFile(filepath.Join(dir, "workflows.mjs"), []byte(catalogFixturePlugin), 0600); err != nil {
					t.Fatal(err)
				}
				extra = fmt.Sprintf(`
- insert:
    - id: catalog-workflows
      name: ./workflows.mjs
    - id: catalog-test-mcp
      name: '@deepseek-ai/dsh-mcp-client'
      config:
        transport: stdio
        serverName: fixture
        command: %q
        args: [%q]
        failOnStartupError: true
`, filepath.Join(filepath.Dir(os.Getenv("CAPRI_TEST_DSH_BIN")), "node"), script)
			}
			cfg := filepath.Join(dir, config)
			current, err := os.ReadFile(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(cfg, append(current, extra...), 0600); err != nil {
				t.Fatal(err)
			}
			host := runtime.New(runtime.Config{Dir: t.TempDir(), Preferred: kind}, driver)
			defer host.Shutdown()
			id, err := host.CreateSession(ctx, capri.SessionConfig{RuntimeID: kind, Cwd: dir})
			if err != nil {
				t.Fatal(err)
			}
			actions := map[string]protocol.Extension{}
			for _, ext := range host.SessionExtensions() {
				actions[ext.Name] = ext
			}
			request := func(name, payload string) (string, error) {
				t.Helper()
				ext, ok := actions[name]
				if !ok {
					t.Fatal("unregistered", name)
				}
				result, err := host.RunSessionExtension(ctx, capri.Target{SessionID: id, Cwd: dir}, kind, ext, json.RawMessage(payload))
				if err != nil {
					return "", err
				}
				bytes, err := json.Marshal(result)
				return string(bytes), err
			}
			read := func(name, payload string) string {
				t.Helper()
				text, err := request(name, payload)
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				if strings.Contains(text, dir) {
					t.Fatalf("%s exposed a native path", name)
				}
				return text
			}
			// MCP connects asynchronously during ACP activation.
			rows := read("mcp/list", "{}")
			for deadline := time.Now().Add(5 * time.Second); !strings.Contains(rows, "fixture://hello") && time.Now().Before(deadline); {
				time.Sleep(50 * time.Millisecond)
				rows = read("mcp/list", "{}")
			}
			for _, part := range []string{"fixture", "echo", "fixture://hello", "fixture://file/{id}"} {
				if !strings.Contains(rows, part) {
					t.Errorf("MCP %q missing: %s", part, rows)
				}
			}
			if body := read("mcp/read-resource", `{"server":"fixture","uri":"fixture://hello"}`); !strings.Contains(body, "A local greeting") {
				t.Fatal(body)
			}
			if _, err := request("mcp/read-resource", `{"server":"missing","uri":"fixture://hello"}`); err == nil {
				t.Error("unknown server")
			}
			plugins := read("plugins/list", "{}")
			if kind == "codex" {
				if hooks := read("hooks/list", "{}"); !strings.Contains(hooks, "fixture-handler") || !strings.Contains(hooks, "untrusted") {
					t.Error("missing native hook or trust status", hooks)
				}
				if _, err := request("mcp/call", `{"server":"fixture","tool":"other"}`); err == nil {
					t.Fatal("unknown tool")
				}
				result := read("mcp/call", `{"server":"fixture","tool":"echo","args":{"value":"local"}}`)
				if !strings.Contains(result, "confirmed-local") {
					t.Fatal(result)
				}
			} else {
				if _, err := request("mcp/call", `{"server":"fixture","tool":"bash"}`); err == nil {
					t.Fatal("non-MCP tool accepted")
				}
				if _, err := request("mcp/call", `{"server":"another","tool":"mcp__fixture__echo"}`); err == nil {
					t.Fatal("tool accepted for a different server")
				}
				if result := read("mcp/call", `{"server":"fixture","tool":"mcp__fixture__echo","args":{"value":"local"}}`); !strings.Contains(result, "confirmed-local") {
					t.Fatal(result)
				}
				if !strings.Contains(plugins, "catalog-test-mcp") {
					t.Error("DSH plugin registry omitted the fixture")
				}
				agents := read("agents/list", "{}")
				if !strings.Contains(agents, "subagent_fork") || !strings.Contains(agents, "spawn") {
					t.Error("DSH agent inventory", agents)
				}
				data := read("workflows/list", "{}")
				var runs []struct {
					RunID, Name, Status string
					Members             []struct{ Label, Outcome, Phase string }
				}
				if json.Unmarshal([]byte(data), &runs) != nil || len(runs) != 2 || runs[0].RunID != "run-b" || runs[0].Status != "" ||
					runs[1].Status != "completed" || len(runs[1].Members) != 1 || runs[1].Members[0].Label != "reviewer" ||
					runs[1].Members[0].Outcome != "completed" || strings.Contains(data, "private-child") {
					t.Error("unexpected workflow data", data)
				}
			}
		})
	}
}

func TestNativeCodexSkillSelection(t *testing.T) {
	driver, dir := nativeRPCDriver(t, "codex")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	result := make(chan bool, 1)
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		select {
		case result <- strings.Contains(string(data), "only-inside-selected-skill") && strings.Contains(string(data), "task details") && !strings.Contains(string(data), "unselected-body"):
		default:
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, `data: {"type":"response.completed","response":{"id":"fixture"}}`+"\n\n")
	}))
	defer model.Close()
	cfg := filepath.Join(dir, "config.toml")
	current, err := os.ReadFile(cfg)
	if err != nil {
		t.Fatal(err)
	}
	replaced := strings.ReplaceAll(string(current), "http://127.0.0.1:1/v1", model.URL+"/v1")
	if err = os.WriteFile(cfg, []byte(replaced), 0600); err != nil {
		t.Fatal(err)
	}
	folder := filepath.Join(dir, "skills", "fixture-test")
	if err := os.MkdirAll(folder, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(folder, "SKILL.md")
	if err := os.WriteFile(path, []byte("---\nname: fixture-test\ndescription: A local test\n---\nonly-inside-selected-skill\n"), 0600); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(dir, "skills", "a-duplicate")
	if err := os.MkdirAll(other, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(other, "SKILL.md"), []byte("---\nname: fixture-test\ndescription: Duplicate name\n---\nunselected-body\n"), 0600); err != nil {
		t.Fatal(err)
	}
	client, info, err := driver.Open(ctx, protocol.OpenOptions{ID: "public", Cwd: dir}, protocol.Sink{Emit: func(protocol.Event) {}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	commands, err := client.(protocol.Commands).Commands(ctx)
	if err != nil {
		t.Fatal(err)
	}
	idx := slices.IndexFunc(commands, func(cmd protocol.Command) bool {
		return cmd.Name == "fixture-test" && cmd.Description == "A local test"
	})
	if idx < 0 {
		t.Fatal("missing skill", commands)
	}
	cmd := commands[idx]
	data, _ := json.Marshal(commands)
	if strings.Contains(string(data), dir) || cmd.ID == "" || cmd.Source != "skill" {
		t.Fatal("private or invalid command", cmd)
	}
	actions := map[string]protocol.Extension{}
	for _, ext := range driver.SessionExtensions() {
		actions[ext.Name] = ext
	}
	source := protocol.HistorySource{ID: "public", Cwd: dir, NativeID: info.NativeID}
	toggle := func(enabled bool) {
		t.Helper()
		body, _ := json.Marshal(map[string]any{"name": cmd.Name, "id": cmd.ID, "enabled": enabled})
		if _, err := actions["skills/toggle"].Run(ctx, source, body); err != nil {
			t.Fatal(err)
		}
	}
	prompt := func(skill capri.ContentBlock) error {
		return client.Start(ctx, protocol.Prompt{ID: "prompt", Blocks: []capri.ContentBlock{{"type": "text", "text": "$fixture-test task details"}, skill}})
	}
	skill := capri.ContentBlock{"type": "skill", "name": cmd.Name, "id": cmd.ID}
	if _, err := actions["skills/list"].Run(ctx, protocol.HistorySource{ID: "another", Cwd: dir, NativeID: info.NativeID}, nil); err == nil {
		t.Fatal("mismatched public session accepted")
	}
	for _, bad := range []capri.ContentBlock{{"type": "skill", "name": cmd.Name, "id": cmd.ID, "path": path}, {"type": "skill", "name": "other", "id": cmd.ID}, {"type": "skill", "name": cmd.Name, "id": "old"}} {
		if err := prompt(bad); err == nil {
			t.Fatal("accepted invalid skill", bad)
		}
	}
	toggle(false)
	if err := prompt(skill); err == nil {
		t.Fatal("disabled skill still invocable")
	}
	toggle(true)
	if err := prompt(skill); err != nil {
		t.Fatal(err)
	}
	select {
	case injected := <-result:
		if !injected {
			t.Fatal("native prompt did not contain the selected skill body and task")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
