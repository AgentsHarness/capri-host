package server

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type branchDriver struct{ peer *branchPeer }

type branchPeer struct {
	*minimalPeer
	name string
}

func (*branchDriver) Info() capri.RuntimeInfo {
	return capri.RuntimeInfo{ID: "branches", Available: true, Capabilities: map[string]bool{"compact": true, "fork": true, "clone": true, "branchTree": true}}
}

func (d *branchDriver) Open(_ context.Context, opts protocol.OpenOptions, sink protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	d.peer = &branchPeer{minimalPeer: &minimalPeer{done: make(chan struct{}), sink: sink}}
	return d.peer, protocol.OpenResult{NativeID: "source", WindowSize: 1000}, nil
}

func (*branchDriver) Rename(_ context.Context, peer protocol.Peer, title string) (string, error) {
	if title == "rejected" {
		return "", protocol.ErrInvalid
	}
	peer.(*branchPeer).name = title
	return title, nil
}

func (p *branchPeer) Compact(_ context.Context, instructions string) (map[string]any, error) {
	detail := &protocol.Compaction{Reason: "manual", TokensBefore: 900, TokensAfter: 100}
	p.sink.Emit(protocol.Event{Type: protocol.CompactStarted, Compaction: detail})
	if instructions == "cancel" {
		p.sink.Emit(protocol.Event{Type: protocol.CompactCancelled, Compaction: detail})
		return nil, protocol.ErrConflict
	}
	p.sink.Emit(protocol.Event{Type: protocol.CompactCompleted, Compaction: detail, Context: &capri.ContextUsage{}})
	return map[string]any{"summary": instructions}, nil
}

func (*branchDriver) Branch(_ context.Context, source protocol.HistorySource, action, entryID string) (protocol.BranchResult, error) {
	type row = map[string]any
	var result protocol.BranchResult
	switch action {
	case "list":
		result.Data = row{"messages": []any{row{"entryId": "u", "text": "hello"}}}
	case "tree":
		message := row{"role": "user", "content": []any{row{"type": "text", "text": "hello"}, row{"type": "image", "data": "secret"}}}
		result.Data = row{"tree": []any{row{"entry": row{"id": "u", "message": message}}}, "leafId": "u"}
	case "fork", "clone":
		if action == "fork" {
			if entryID != "u" {
				return result, protocol.ErrInvalid
			}
			result.Data = row{"text": "hello"}
		}
		file := filepath.Join(source.Cwd, action+".jsonl")
		if err := os.WriteFile(file, []byte("{}\n"), 0600); err != nil {
			return result, err
		}
		result.Session = &protocol.DiscoveredSession{HistorySource: protocol.HistorySource{
			ID: "branches_" + action, NativeID: action, File: file, Limit: 3, Cwd: source.Cwd,
		}}
	}
	return result, nil
}

func TestNativeBranchAndCompactRoutes(t *testing.T) {
	dir := t.TempDir()
	driver := &branchDriver{}
	host := runtime.New(runtime.Config{Dir: dir}, driver, minimalDriver{})
	defer host.Shutdown()
	s := New(config.Config{}, host)
	id := createActiveSessionIn(t, s, dir, "branches")
	peer := driver.peer
	prefix := `{"sessionId":"` + id + `",`
	const branch = "/api/session/branch"
	const compact = "/api/session/compact"
	post := func(path, body string, code int) map[string]any {
		t.Helper()
		rec := postJSON(t, s, path, body)
		data := decodeBody(t, rec)
		if rec.Code != code || data["ok"] != (code == 200) || strings.Contains(rec.Body.String(), "secret") {
			t.Fatalf("%s: %d %s", path, rec.Code, rec.Body)
		}
		result, _ := data["result"].(map[string]any)
		return result
	}
	post(capri.RenamePath, prefix+`"title":"source name"}`, 200)
	post(capri.RenamePath, prefix+`"title":"rejected"}`, 400)
	if peer.name != "source name" || host.SessionStateOf(id).Title != peer.name {
		t.Fatal("rename failed to preserve the last accepted native title")
	}
	if _, err := host.CloseSession(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	post(branch, prefix+`"action":"fork"}`, 400)
	post(branch, prefix+`"action":"switch_session"}`, 400)
	post(branch, `{"action":"list"}`, 400)
	post(compact, `{}`, 400)
	post(compact, `{"sessionId":"missing"}`, 404)
	other := createActiveSessionIn(t, s, dir, "example")
	post(branch, `{"sessionId":"`+other+`","action":"clone"}`, 422)
	post(compact, `{"sessionId":"`+other+`"}`, 422)
	if messages := post(branch, prefix+`"action":"list"}`, 200)["messages"].([]any); messages[0].(map[string]any)["entryId"] != "u" {
		t.Fatal(messages)
	}
	tree := post(branch, prefix+`"action":"tree"}`, 200)
	if tree["leafId"] != "u" || tree["tree"].([]any)[0].(map[string]any)["forkable"] != true {
		t.Fatal(tree)
	}
	fork := post(branch, prefix+`"action":"fork","entryId":"u"}`, 200)
	clone := post(branch, prefix+`"action":"clone"}`, 200)
	if fork["text"] != "hello" || fork["sessionId"] != "branches_fork" || clone["sessionId"] != "branches_clone" || host.SessionStateOf("branches_fork") == nil || host.SessionStateOf("branches_clone") == nil || driver.peer != peer {
		t.Fatal(fork, clone)
	}
	if _, _, err := host.PromptWithOpts(t.Context(), id, []capri.ContentBlock{{"type": "text", "text": "busy"}}, capri.PromptOpts{}); err != nil {
		t.Fatal(err)
	}
	peer = driver.peer
	if peer.name != "source name" {
		t.Fatal("name was lost before the first native message")
	}
	post(compact, prefix+`"customInstructions":"never abort"}`, 409)
	post(branch, prefix+`"action":"clone"}`, 409)
	used := int64(900)
	peer.sink.Emit(protocol.Event{Type: protocol.Usage, Context: &capri.ContextUsage{Used: &used}})
	peer.sink.Emit(protocol.Event{Type: protocol.Done})
	post(compact, prefix+`"customInstructions":"cancel"}`, 409)
	if state := host.SessionStateOf(id); state.Busy || state.Context.Used == nil || *state.Context.Used != 900 {
		t.Fatal("cancel lost context", state)
	}
	ch, unsub := host.Subscribe()
	defer unsub()
	if result := post(compact, prefix+`"customInstructions":"retain tests"}`, 200); result["summary"] != "retain tests" {
		t.Fatal(result)
	}
	if state := host.SessionStateOf(id); state.Busy || state.Context.Used != nil || state.Context.Size != 1000 {
		t.Fatal("stale usage", state)
	}
	seen := map[string]int{}
	for len(ch) != 0 {
		event := <-ch
		kind := event["type"].(string)
		seen[kind]++
		if kind == "auto_compact_completed" && (event["sessionId"] != id || event["update"].(map[string]any)["tokens_after"] != int64(100)) {
			t.Fatal(event)
		}
	}
	if seen["auto_compact_started"] != 1 || seen["auto_compact_completed"] != 1 || seen["usage"] != 1 || seen["done"] != 0 {
		t.Fatal(seen)
	}
}
