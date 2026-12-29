package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/acp"
	"github.com/AgentsHarness/capri-host/internal/adapters/grok"
	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/eventbus"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// No native backend, model controller, history, or statistics implementation.
type minimalDriver struct{}

func (minimalDriver) Info() capri.RuntimeInfo {
	return capri.RuntimeInfo{ID: "example", Name: "Example", Available: true, Capabilities: map[string]bool{capri.ClientResponseCap: true, capri.SessionStats: true, capri.SessionInfo: true, capri.Permissions: true, capri.SessionUsage: true}}
}

func (minimalDriver) Open(_ context.Context, opts protocol.OpenOptions, sink protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	return &minimalPeer{sink: sink, done: make(chan struct{})}, protocol.OpenResult{NativeID: "native-" + opts.ID}, nil
}

type minimalPeer struct {
	sink protocol.Sink
	done chan struct{}
}

func (p *minimalPeer) Start(_ context.Context, prompt protocol.Prompt) error {
	p.sink.Ask(protocol.Interaction{Kind: protocol.Permission, Title: "Continue?", Options: []protocol.Option{
		{ID: "once", Label: "Allow"}, {ID: "always", Label: "Allow"},
	}}, func(answer protocol.Answer) error {
		p.sink.Emit(protocol.Event{Type: protocol.Text, TurnID: prompt.ID, Text: answer.OptionID})
		p.sink.Emit(protocol.Event{Type: protocol.Usage, TurnID: prompt.ID, Usage: &protocol.UsageDelta{Tokens: capri.Tokens{TotalTokens: 12, ModelCalls: 1}}})
		p.sink.Emit(protocol.Event{Type: protocol.Done, TurnID: prompt.ID})
		return nil
	})
	return nil
}

func (p *minimalPeer) Cancel(context.Context) error {
	p.sink.Emit(protocol.Event{Type: protocol.Cancelled})
	return nil
}
func (p *minimalPeer) Close()                { close(p.done) }
func (p *minimalPeer) Done() <-chan struct{} { return p.done }

func TestCapriHostWithoutNativeBackend(t *testing.T) {
	dir := t.TempDir()
	cfg := runtime.Config{HostID: "test", Dir: dir}
	host := runtime.New(cfg, minimalDriver{})
	t.Cleanup(host.Shutdown)
	s := New(config.Config{}, host)
	ch, unsub := host.Subscribe()
	defer unsub()
	sid := createActiveSessionIn(t, s, dir, "example")
	if state := host.Snapshot(); !state.Ready || state.DefaultRuntimeID != "example" || len(state.Runtimes) != 1 {
		t.Fatal(state)
	}
	for _, path := range []string{capri.CompactPath, capri.HostGoalStatusPath} {
		rec := postJSON(t, s, path, `{"sessionId":"`+sid+`"}`)
		if rec.Code != http.StatusUnprocessableEntity {
			t.Fatalf("%s returned %d", path, rec.Code)
		}
	}
	if rec := postJSON(t, s, capri.SessionPlanPath, `{"sessionId":"`+sid+`","cwd":`+quotedPath(t, dir)+`}`); rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("%s returned %d", capri.SessionPlanPath, rec.Code)
	}
	if rec := postJSON(t, s, capri.GrokBtwPath, "{}"); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("unregistered provider route: %d", rec.Code)
	}
	if rec := postJSON(t, s, capri.RecentPath, `{"limit":1}`); rec.Code != 200 || len(decodeBody(t, rec)["result"].([]any)) != 1 {
		t.Fatal(rec.Body)
	}
	prompt := `{"sessionId":"` + sid + `","messageId":"one","blocks":[{"type":"text","text":"hello"}]}`
	if rec := postJSON(t, s, capri.PromptPath, prompt); rec.Code != 200 {
		t.Fatal(rec.Body)
	}
	ask := waitEvent(t, ch, func(ev capri.Event) bool { return ev["type"] == "client_request" })
	pending := host.Snapshot().PendingRequests
	if len(pending) != 1 || pending[0].RequestID != ask["requestId"] || pending[0].SessionID != sid || pending[0].DeadlineAt == 0 || pending[0].DeadlineAt != ask["deadlineAt"] {
		t.Fatal(pending, ask)
	}
	response := fmt.Sprintf(`{"sessionId":%q,"requestId":%q,"receivedAt":%d,"interactionKind":%q,"result":{"outcome":"accepted",`, sid, pending[0].RequestID, pending[0].ReceivedAt, pending[0].InteractionKind)
	if rec := postJSON(t, s, capri.RespondPath, response+`"answers":{"Continue?":["Allow"]}}}`); rec.Code != 400 {
		t.Fatal("ambiguous approval accepted", rec.Body)
	}
	if rec := postJSON(t, s, capri.RespondPath, response+`"optionId":"once"}}`); rec.Code != 200 {
		t.Fatal(rec.Body)
	}
	chunk := waitEvent(t, ch, func(ev capri.Event) bool { return ev["type"] == "chunk" })
	if chunk["text"] != "once" || chunk["runtimeId"] != "example" {
		t.Fatal(chunk)
	}
	for _, kind := range []string{"turn_completed", "done"} {
		ev := waitEvent(t, ch, func(ev capri.Event) bool { return ev["type"] == kind })
		if ev["sessionId"] != sid || ev["promptId"] != "one" {
			t.Fatal("missing turn identity", ev)
		}
	}
	host.Shutdown()
	restored := runtime.New(cfg, minimalDriver{})
	defer restored.Shutdown()
	reader := New(config.Config{}, restored)
	req := `{"sessionId":"` + sid + `","cwd":` + quotedPath(t, dir) + `,"detail":"meta","turnIndex":1}`
	page := decodeBody(t, postJSON(t, reader, capri.UpdatesPath, req))
	if _, exists := page["updates"]; exists || page["projected"] != "meta" || page["totalCount"] != 4.0 || len(page["promptStarts"].([]any)) != 1 {
		t.Fatal(page)
	}
}

func createActiveSessionIn(t *testing.T, s *Server, cwd, runtimeID string) string {
	t.Helper()
	body, err := json.Marshal(capri.SessionConfig{Cwd: cwd, RuntimeID: runtimeID})
	if err != nil {
		t.Fatal(err)
	}
	rec := postJSON(t, s, capri.CreatePath, string(body))
	data := decodeBody(t, rec)
	id, _ := data["sessionId"].(string)
	if rec.Code != 200 || id == "" || data["runtimeId"] != runtimeID {
		t.Fatalf("create %s: %s", runtimeID, rec.Body)
	}
	return id
}

func TestCapriMixedBackendOwnership(t *testing.T) {
	t.Setenv(ACPHostFakeAgentEnv, "1")
	dir := t.TempDir()
	bus := eventbus.NewEventBus()
	native := &grok.Driver{Bridge: acp.NewBridgeOn(acp.GrokConfig{Bin: os.Args[0], HostID: "h", GrokHome: dir, LastSessionFile: filepath.Join(dir, "last.json")}, bus)}
	host := runtime.New(runtime.Config{HostID: "h", Dir: dir, Bus: bus, Preferred: "grok"}, native, minimalDriver{})
	defer host.Shutdown()
	s := New(config.Config{}, host)
	id := createActiveSessionIn(t, s, dir, "grok")
	writeGrokSummary(t, dir, "/tmp", id)
	// Even before the second runtime creates a session, its presence makes opaque IDs ambiguous.
	first := decodeBody(t, postJSON(t, s, capri.RecentPath, `{"limit":10}`))
	rows := first["result"].([]any)
	if len(rows) != 1 || rows[0].(map[string]any)["runtimeId"] != "grok" {
		t.Fatal("single catalog lost its owner", first)
	}
	other := createActiveSessionIn(t, s, dir, "example")
	if id != "sess-new" || host.Snapshot().DefaultRuntimeID != "grok" {
		t.Fatal(id)
	}
	recent := decodeBody(t, postJSON(t, s, capri.RecentPath, `{"limit":10}`))["result"].([]any)
	full := decodeBody(t, postJSON(t, s, capri.WorkspacesPath, `{}`))["result"].(map[string]any)
	groups := full["all_sessions"].(map[string]any)
	grouped := append(groups["/tmp"].([]any), groups[dir].([]any)...)
	for _, summaries := range [][]any{recent, grouped} {
		owners := map[string]any{}
		for _, raw := range summaries {
			row := raw.(map[string]any)
			owners[row["info"].(map[string]any)["id"].(string)] = row["runtimeId"]
		}
		if len(summaries) != 2 || owners[id] != "grok" || owners[other] != "example" {
			t.Fatal("incorrect catalog ownership", summaries)
		}
	}
	target := `{"runtimeId":"grok","sessionId":"sess-new"}`
	if rec := postJSON(t, s, capri.RuntimeModelsPath, target); rec.Code != 200 || decodeBody(t, rec)["models"] == nil {
		t.Fatal(rec.Body)
	}
	if rec := postJSON(t, s, capri.GrokMemoryFlushPath, target); rec.Code != 200 || decodeBody(t, rec)["ok"] != true {
		t.Fatal(rec.Body)
	}
	if rec := postJSON(t, s, capri.GrokMemoryFlushPath, `{"sessionId":"unowned"}`); rec.Code != 404 {
		t.Fatal(rec.Body)
	}
	for _, path := range []string{capri.GrokMemoryFlushPath, capri.CompactPath, "/api/queue/clear", capri.GrokModeResetPath} {
		rec := postJSON(t, s, path, `{"sessionId":"`+other+`"}`)
		if rec.Code != 422 {
			t.Fatalf("wrong provider received %s: %s", path, rec.Body)
		}
	}
	if rec := postJSON(t, s, capri.CompactPath, `{"sessionId":"sess-new"}`); rec.Code != 200 {
		t.Fatal(rec.Body)
	}
	ch, unsub := host.Subscribe()
	defer unsub()
	start := host.LastSeq()
	if rec := postJSON(t, s, capri.PromptPath, `{"sessionId":"sess-new","blocks":[{"type":"text","text":"hi"}],"meta":{"promptId":"one"}}`); rec.Code != 200 {
		t.Fatal(rec.Body)
	}
	var terminals int
	waitEvent(t, ch, func(ev capri.Event) bool {
		start++
		if ev["seq"] != start {
			t.Fatalf("sequence gap at %d: %v", start, ev)
		}
		if ev["type"] == "turn_completed" || ev["type"] == "done" {
			if ev["promptId"] != "one" {
				t.Fatal("missing Grok turn identity", ev)
			}
			terminals++
		}
		return ev["type"] == "done" && ev["sessionId"] == id
	})
	if terminals != 1 || host.SessionStateOf(other).Busy {
		t.Fatal("duplicate terminal or crossed session")
	}
	if _, err := os.Stat(filepath.Join(dir, "sessions", id+".jsonl")); !os.IsNotExist(err) {
		t.Fatal("native history was recorded twice")
	}
}
