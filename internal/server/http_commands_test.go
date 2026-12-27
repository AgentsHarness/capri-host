package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/acp"
	"github.com/AgentsHarness/capri-host/internal/adapters/grok"
	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/eventbus"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type commandDriver struct{ id string }

func (d commandDriver) Info() capri.RuntimeInfo {
	return capri.RuntimeInfo{ID: d.id, Available: true, Capabilities: map[string]bool{capri.Commands: true, capri.SessionStats: true, capri.SessionInfo: true}}
}

func (d commandDriver) Open(_ context.Context, opts protocol.OpenOptions, sink protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	return &commandPeer{minimalPeer{sink, make(chan struct{})}, d.id}, protocol.OpenResult{NativeID: opts.ID}, nil
}

type commandPeer struct {
	minimalPeer
	id string
}

func (p *commandPeer) Commands(context.Context) ([]protocol.Command, error) {
	if p.id == "empty" {
		return nil, nil
	}
	return []protocol.Command{
		{Name: "inspect", Invocation: "/tool:inspect", Aliases: []string{"show", "bad alias"}, ArgHint: "目标"},
		{Name: "bad", Invocation: "/other --args"}, {Name: "/private/path"},
	}, nil
}

func (p *commandPeer) Start(_ context.Context, prompt protocol.Prompt) error {
	p.sink.Emit(protocol.Event{Type: protocol.Text, TurnID: prompt.ID, Text: prompt.Blocks[0]["text"].(string)})
	p.sink.Emit(protocol.Event{Type: protocol.Done, TurnID: prompt.ID})
	return nil
}

func TestCommandCatalogAndPrompt(t *testing.T) {
	dir := t.TempDir()
	host := runtime.New(runtime.Config{Dir: dir}, commandDriver{"tools"}, commandDriver{"empty"}, minimalDriver{})
	defer host.Shutdown()
	s := New(config.Config{}, host)
	hello := readSSEHello(t, s)
	for _, path := range []string{capri.StatusPath, capri.RuntimesPath} {
		rec := httptest.NewRecorder()
		s.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "http://127.0.0.1"+path, nil))
		data := decodeBody(t, rec)
		if hello["capabilityVersion"] != float64(capri.CapabilityVersion) || data["capabilityVersion"] != hello["capabilityVersion"] || !reflect.DeepEqual(data["runtimes"], hello["runtimes"]) {
			t.Fatal(path)
		}
	}
	for _, row := range host.Snapshot().Runtimes {
		if row.CapabilityVersion != capri.CapabilityVersion || !row.Capabilities[capri.SessionStats] || row.Capabilities[capri.Commands] != (row.ID != "example") {
			t.Fatal(row)
		}
	}
	id := createActiveSessionIn(t, s, dir, "tools")
	other := createActiveSessionIn(t, s, dir, "example")
	empty := createActiveSessionIn(t, s, dir, "empty")
	for body, code := range map[string]int{
		`{}`: 400, `{"sessionId":"missing"}`: 404, `{"sessionId":"` + other + `"}`: 422,
		`{"sessionId":"` + id + `","runtimeId":"example"}`: 404, `{"sessionId":"` + id + `","cwd":"/other"}`: 404,
	} {
		if rec := postJSON(t, s, capri.CommandsPath, body); rec.Code != code {
			t.Fatalf("%s: %d %s", body, rec.Code, rec.Body)
		}
	}
	rec := postJSON(t, s, capri.CommandsPath, `{"sessionId":"`+empty+`"}`)
	if !reflect.DeepEqual(decodeBody(t, rec)["result"], []any{}) {
		t.Fatal(rec.Body)
	}
	rec = postJSON(t, s, capri.CommandsPath, fmt.Sprintf(`{"sessionId":%q,"cwd":%q,"runtimeId":"tools"}`, id, dir))
	rows := decodeBody(t, rec)["result"].([]any)
	item := rows[0].(map[string]any)
	if len(rows) != 1 || item["invocation"] != "/tool:inspect" || item["argHint"] != "目标" || !reflect.DeepEqual(item["aliases"], []any{"show"}) {
		t.Fatal(rows)
	}
	ch, unsub := host.Subscribe()
	defer unsub()
	text := item["invocation"].(string) + ` "a  b" 中文`
	rec = postJSON(t, s, capri.PromptPath, fmt.Sprintf(`{"sessionId":%q,"blocks":[{"type":"text","text":%q}]}`, id, text))
	if rec.Code != 200 || waitEvent(t, ch, func(ev capri.Event) bool { return ev["type"] == "chunk" })["text"] != text {
		t.Fatal(rec.Body)
	}
}

func TestNativeCommandAnnouncementOrder(t *testing.T) {
	for _, phase := range []string{"EARLY", "LATE", "REPLAY"} {
		t.Run(phase, func(t *testing.T) {
			t.Setenv(ACPHostFakeAgentEnv, "1")
			key := "CAPRI_FIXTURE_COMMANDS_" + phase
			if phase == "REPLAY" {
				key = "CAPRI_FIXTURE_COMMANDS_LATE"
			}
			t.Setenv(key, fmt.Sprintf(`{"sessionId":"sess-new","_meta":{"isReplay":%t},"update":{"sessionUpdate":"available_commands_update","availableCommands":[{"name":"check","input":{"hint":"path"},"_meta":{"qualifiedName":"team:check","path":"private"}}]}}`, phase == "REPLAY"))
			dir, bus := t.TempDir(), eventbus.NewEventBus()
			log := filepath.Join(dir, "agent-requests.jsonl")
			t.Setenv(ACPHostFakeAgentRecordRequests, log)
			native := &grok.Driver{Bridge: acp.NewBridgeOn(acp.GrokConfig{Bin: os.Args[0], GrokHome: dir, LastSessionFile: filepath.Join(dir, "last.json")}, bus)}
			host := runtime.New(runtime.Config{Dir: dir, Bus: bus}, native)
			defer host.Shutdown()
			ch, unsubscribe := host.Subscribe()
			defer unsubscribe()
			s := New(config.Config{}, host)
			createActiveSessionIn(t, s, dir, "grok")
			rec := postJSON(t, s, capri.CommandsPath, `{"sessionId":"sess-new"}`)
			if rec.Code != 200 || strings.Contains(rec.Body.String(), "private") {
				t.Fatal(rec.Body)
			}
			items := decodeBody(t, rec)["result"].([]any)
			if len(items) != 2 || items[1].(map[string]any)["enabled"] != false {
				t.Fatal(items)
			}
			first := items[0].(map[string]any)
			calls := readRecordedRequests(t, log)
			counts := make(map[string]int)
			for _, req := range calls {
				counts[req["method"].(string)]++
			}
			wantList := 1
			if phase == "EARLY" {
				wantList = 0
			}
			if counts["_x.ai/commands/list"] != wantList || counts["_x.ai/skills/list"] != 1 {
				t.Fatal(counts)
			}
			params := findRequest(t, calls, "_x.ai/skills/list")["params"].(map[string]any)
			if params["sessionId"] != "sess-new" || params["cwd"] != dir {
				t.Fatal(params)
			}
			if phase == "REPLAY" {
				if first["name"] != "from-list" {
					t.Fatal(first)
				}
				return
			}
			if first["invocation"] != "/check" || first["qualifiedName"] != "team:check" || first["argHint"] != "path" {
				t.Fatal(first)
			}
			// Live and RPC rows must serialize identically. Only the full read adds the disabled skill.
			ev := waitEvent(t, ch, func(ev capri.Event) bool { return ev["type"] == "commands_update" })
			raw, err := json.Marshal(ev["commands"])
			if err != nil {
				t.Fatal(err)
			}
			var announced []any
			if json.Unmarshal(raw, &announced) != nil || ev["sessionId"] != "sess-new" || !reflect.DeepEqual(announced, items[:1]) {
				t.Fatalf("announcement %s does not match active commands %v", raw, items[:1])
			}
		})
	}
}

func TestExtensionWriteTargetsAndDeduplication(t *testing.T) {
	t.Setenv(ACPHostFakeAgentEnv, "1")
	dir, bus := t.TempDir(), eventbus.NewEventBus()
	log := filepath.Join(dir, "agent-requests.jsonl")
	t.Setenv(ACPHostFakeAgentRecordRequests, log)
	native := &grok.Driver{Bridge: acp.NewBridgeOn(acp.GrokConfig{Bin: os.Args[0], GrokHome: dir, LastSessionFile: filepath.Join(dir, "last.json")}, bus)}
	host := runtime.New(runtime.Config{Dir: dir, Bus: bus}, native, minimalDriver{})
	defer host.Shutdown()
	s := New(config.Config{}, host)
	createActiveSessionIn(t, s, dir, "grok")
	other := createActiveSessionIn(t, s, dir, "example")
	for _, tc := range []struct {
		path, body string
	}{
		{capri.CatalogSkillsManagePath, `{"sessionId":"sess-new","name":"verify","enabled":true}`},
		{capri.CatalogHooksManagePath, `{"sessionId":"sess-new","action":"reload"}`},
	} {
		for body, code := range map[string]int{
			`{"sessionId":"missing"}`: 404, `{"sessionId":"sess-new","cwd":"/other"}`: 404, `{"sessionId":"` + other + `"}`: 422,
		} {
			if rec := postJSON(t, s, tc.path, body); rec.Code != code {
				t.Fatalf("%s: %d %s", tc.path, rec.Code, rec.Body)
			}
		}
		for _, scope := range []string{idemScopeDirect, "root"} {
			rec := httptest.NewRecorder()
			s.Handler().ServeHTTP(rec, idemRequest("POST", "http://127.0.0.1"+tc.path, tc.body, "action"+tc.path, scope))
			if rec.Code != 200 || scope == "root" && rec.Header().Get(idemHeaderReplay) != "true" {
				t.Fatal(tc.path, rec.Code, rec.Body)
			}
		}
	}
	reqs := readRecordedRequests(t, log)
	if params := findRequest(t, reqs, "_x.ai/skills/toggle")["params"].(map[string]any); params["cwd"] != dir || params["name"] != "verify" {
		t.Fatal(params)
	}
	if params := findRequest(t, reqs, "_x.ai/hooks/action")["params"].(map[string]any); params["sessionId"] != "sess-new" {
		t.Fatal(params)
	}
}
