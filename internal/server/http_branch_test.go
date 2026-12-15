package server

import (
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/acp"
	"github.com/AgentsHarness/capri-host/internal/adapters/grok"
	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type branchDriver struct {
	peer   *branchPeer
	caps   map[string]bool
	writes atomic.Int32
	empty  bool
}

type branchPeer struct {
	*minimalPeer
	name string
}

func (d *branchDriver) Info() capri.RuntimeInfo {
	if d.caps != nil {
		return capri.RuntimeInfo{ID: "branches", Available: true, Capabilities: d.caps}
	}
	return capri.RuntimeInfo{ID: "branches", Available: true, Capabilities: map[string]bool{capri.ClientResponseCap: true, capri.Permissions: true, capri.Compact: true, "fork": true, "clone": true, "branchTree": true}}
}

func (d *branchDriver) Open(_ context.Context, opts protocol.OpenOptions, sink protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	id := opts.NativeID
	if id == "" {
		id = "source"
	}
	d.peer = &branchPeer{minimalPeer: &minimalPeer{done: make(chan struct{}), sink: sink}}
	return d.peer, protocol.OpenResult{NativeID: id, File: opts.File, WindowSize: 1000}, nil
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

func (d *branchDriver) Branch(_ context.Context, source protocol.HistorySource, action, entryID string) (protocol.BranchResult, error) {
	var result protocol.BranchResult
	if d.empty {
		return result, nil
	}
	message := capri.BranchMessage{EntryID: "u", Text: "hello"}
	switch action {
	case "list":
		result.Data.Messages = []capri.BranchMessage{message}
	case "tree":
		result.Data.Tree = []capri.BranchNode{{BranchMessage: message, Role: "user", Leaf: true, Forkable: true}}
		result.Data.LeafID = new("u")
	case "fork", "clone":
		d.writes.Add(1)
		if action == "fork" {
			if entryID != "u" {
				return result, protocol.ErrInvalid
			}
			result.Data.Text = new("hello")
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

func TestEmptyBranchResults(t *testing.T) {
	dir := t.TempDir()
	host := runtime.New(runtime.Config{Dir: dir}, &branchDriver{empty: true})
	defer host.Shutdown()
	s := New(config.Config{}, host)
	id := createActiveSessionIn(t, s, dir, "branches")
	for action, want := range map[string]map[string]any{
		"list": {"messages": []any{}},
		"tree": {"tree": []any{}, "leafId": ""},
	} {
		body := fmt.Sprintf(`{"sessionId":%q,"action":%q}`, id, action)
		rec := postJSON(t, s, capri.BranchPath, body)
		if rec.Code != 200 || !reflect.DeepEqual(decodeBody(t, rec)["result"], want) {
			t.Fatalf("%s: %d %s", action, rec.Code, rec.Body)
		}
	}
}

func TestIndependentBranchCapabilities(t *testing.T) {
	for _, capability := range []string{capri.Fork, capri.BranchTree} {
		t.Run(capability, func(t *testing.T) {
			dir := t.TempDir()
			driver := &branchDriver{caps: map[string]bool{capability: true, capri.ForkIncludesTurn: true, capri.Clone: false, capri.WorktreeResume: true, capri.RewindFiles: true}}
			host := runtime.New(runtime.Config{Dir: dir}, driver)
			defer host.Shutdown()
			s := New(config.Config{}, host)
			id := createActiveSessionIn(t, s, dir, "branches")
			hello := readSSEHello(t, s)
			for _, path := range []string{capri.StatusPath, capri.RuntimesPath} {
				rec := httptest.NewRecorder()
				s.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "http://127.0.0.1"+path, nil))
				if !reflect.DeepEqual(decodeBody(t, rec)["runtimes"], hello["runtimes"]) {
					t.Fatal(path)
				}
			}
			info := host.Snapshot().Runtimes[0]
			for _, key := range []string{capri.Fork, capri.BranchTree, capri.Clone, capri.WorktreeResume, capri.RewindFiles} {
				if enabled, ok := info.Capabilities[key]; !ok || enabled != (key == capability) || info.CapabilityVersion != capri.CapabilityVersion {
					t.Fatal(info)
				}
			}
			for _, action := range []string{"list", "tree", "clone", "fork"} {
				body := fmt.Sprintf(`{"sessionId":%q,"action":%q`, id, action)
				if action == "fork" {
					body += `,"entryId":"u"`
				}
				for _, mismatch := range []string{`,"runtimeId":"other"}`, `,"cwd":"/mismatch"}`} {
					if rec := postJSON(t, s, capri.BranchPath, body+mismatch); rec.Code != 404 {
						t.Fatal(rec.Body)
					}
				}
				rec := postJSON(t, s, capri.BranchPath, body+`}`)
				allowed := capability == capri.BranchTree && action == "tree" || capability == capri.Fork && (action == "fork" || action == "list")
				if allowed && rec.Code != 200 || !allowed && rec.Code != 422 {
					t.Fatalf("%s: %d %s", action, rec.Code, rec.Body)
				}
				if allowed && action == "fork" {
					child := decodeBody(t, rec)["result"].(map[string]any)
					if child["includesTurn"] != true || child["text"] != nil {
						t.Fatal(child)
					}
				}
				if allowed && action == "tree" {
					row := decodeBody(t, rec)["result"].(map[string]any)["tree"].([]any)[0].(map[string]any)
					if row["forkable"] != false || row["leaf"] != true || strings.Contains(rec.Body.String(), "secret") {
						t.Fatal(row)
					}
				}
			}
		})
	}
}

func TestBranchConcurrentReplayAfterIndexFailure(t *testing.T) {
	dir := t.TempDir()
	driver := &branchDriver{}
	host := runtime.New(runtime.Config{Dir: dir}, driver)
	defer host.Shutdown()
	s := New(config.Config{}, host)
	id := createActiveSessionIn(t, s, dir, "branches")
	index := filepath.Join(dir, "sessions")
	if err := os.Rename(index, index+".saved"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(index, []byte("unwritable index"), 0600); err != nil {
		t.Fatal(err)
	}
	body := fmt.Sprintf(`{"sessionId":%q,"action":"fork","entryId":"u"}`, id)
	post := func(scope, body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		s.Handler().ServeHTTP(rec, idemRequest("POST", "http://127.0.0.1"+capri.BranchPath, body, "branch-once", scope))
		return rec
	}
	results := make(chan *httptest.ResponseRecorder, 2)
	for _, scope := range []string{"root", "direct"} {
		go func() { results <- post(scope, body) }()
	}
	replays := 0
	for range 2 {
		rec := <-results
		if rec.Code != 200 {
			t.Fatal(rec.Code, rec.Body)
		}
		if rec.Header().Get(idemHeaderReplay) != "" {
			replays++
		}
		child := decodeBody(t, rec)["result"].(map[string]any)
		if child["sessionId"] != "branches_fork" || child["warning"] == nil || child["canReopen"] != true || child["text"] != "hello" {
			t.Fatal(child)
		}
	}
	if replays != 1 || driver.writes.Load() != 1 || host.SessionStateOf("branches_fork") == nil || host.SessionStateOf(id) == nil {
		t.Fatal("missing source/child or duplicate write")
	}
	if rec := post("direct", strings.Replace(body, `"u"`, `"x"`, 1)); rec.Code != 409 || idemCodeOf(t, rec) != idemCodeConflict {
		t.Fatal(rec.Code, rec.Body)
	}
	if _, err := host.ResumeSession(t.Context(), "branches_fork", dir); err == nil {
		t.Fatal("reopen hid the index failure")
	}
	if err := os.Rename(index, index+".broken"); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(index+".saved", index); err != nil {
		t.Fatal(err)
	}
	if _, err := host.ResumeSession(t.Context(), "branches_fork", dir); err != nil {
		t.Fatal(err)
	}
	host.Shutdown()
	restored := runtime.New(runtime.Config{Dir: dir}, driver)
	defer restored.Shutdown()
	if restored.SessionStateOf("branches_fork") == nil || restored.SessionStateOf(id) == nil || driver.writes.Load() != 1 {
		t.Fatal("reopening did not recover both sessions with the original child ID")
	}
	if _, _, err := restored.PromptWithOpts(t.Context(), "branches_fork", []capri.ContentBlock{{"type": "text", "text": "continue here"}}, capri.PromptOpts{}); err != nil {
		t.Fatal(err)
	}
	if !restored.SessionStateOf("branches_fork").AwaitingInput || restored.SessionStateOf(id).Busy {
		t.Fatal("the child must accept a new turn independently of the source")
	}
}

func nativeHistoryServer(t *testing.T) (*Server, *acp.Bridge, string) {
	t.Helper()
	_, b, configFile := newFakeAgentServerWithGrokHome(t)
	native := &grok.Driver{Bridge: b}
	host := runtime.New(runtime.Config{Dir: t.TempDir()}, native, minimalDriver{})
	t.Cleanup(host.Shutdown)
	return New(config.Config{}, host), b, filepath.Dir(configFile)
}

func TestRewindRequiresCurrentSourceAndReplaysConfirmedWrite(t *testing.T) {
	s, b, home := nativeHistoryServer(t)
	cwd := t.TempDir()
	if _, err := b.LoadSession(t.Context(), "first", cwd); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(home, "sessions", acp.EncodeCwdDirname(cwd), "first")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	turn := `{"params":{"sessionId":"first","update":{"sessionUpdate":"user_message_chunk","content":"same"}}}
{"params":{"sessionId":"first","update":{"sessionUpdate":"agent_message_chunk","content":"answer"}}}
`
	if err := os.WriteFile(filepath.Join(dir, "updates.jsonl"), []byte(turn+turn), 0600); err != nil {
		t.Fatal(err)
	}
	prefix := fmt.Sprintf(`{"sessionId":"first","runtimeId":"grok","cwd":%q,`, cwd)
	body := prefix + `"action":"list"}`
	for _, bad := range []string{strings.Replace(body, "grok", "other", 1), strings.Replace(body, cwd, "/other", 1)} {
		if rec := postJSON(t, s, capri.RewindPath, bad); rec.Code != 404 {
			t.Fatal(rec.Code, rec.Body)
		}
	}
	rec := postJSON(t, s, capri.RewindPath, body)
	if rec.Code != 200 {
		t.Fatal(rec.Code, rec.Body)
	}
	points := decodeBody(t, rec)["result"].(map[string]any)["points"].([]any)
	id := points[1].(map[string]any)["entryId"].(string)
	execute := prefix + `"action":"execute","entryId":"` + id + `","mode":"conversation_only","confirmed":true}`
	if rec := postJSON(t, s, capri.RewindPath, strings.Replace(execute, "true", "false", 1)); rec.Code != 400 {
		t.Fatal(rec.Code, rec.Body)
	}
	if rec := postJSON(t, s, capri.RewindPath, strings.Replace(execute, id, "stale", 1)); rec.Code != 409 {
		t.Fatal(rec.Code, rec.Body)
	}
	path := filepath.Join(dir, "updates.jsonl")
	if err := os.WriteFile(path, []byte(strings.Replace(turn, "answer", "edited", 1)+turn), 0600); err != nil {
		t.Fatal(err)
	}
	if rec := postJSON(t, s, capri.RewindPath, execute); rec.Code != 409 {
		t.Fatal("accepted a stale history revision", rec.Code, rec.Body)
	}
	if err := os.WriteFile(path, []byte(turn+turn), 0600); err != nil {
		t.Fatal(err)
	}
	for _, scope := range []string{"direct", "root"} {
		rec := httptest.NewRecorder()
		s.Handler().ServeHTTP(rec, idemRequest("POST", "http://127.0.0.1"+capri.RewindPath, execute, "rewind-once", scope))
		if rec.Code != 200 || (rec.Header().Get(idemHeaderReplay) != "") != (scope == "root") || decodeBody(t, rec)["result"].(map[string]any)["targetPromptIndex"] != float64(1) {
			t.Fatal(rec.Code, rec.Body)
		}
	}
}

func TestWorktreeTargetsOriginalTab(t *testing.T) {
	record := filepath.Join(t.TempDir(), "wire.jsonl")
	t.Setenv(ACPHostFakeAgentRecordRequests, record)
	s, b, _ := nativeHistoryServer(t)
	first, second := t.TempDir(), t.TempDir()
	if _, err := b.LoadSession(t.Context(), "first", first); err != nil {
		t.Fatal(err)
	}
	if _, err := b.LoadSession(t.Context(), "second", second); err != nil {
		t.Fatal(err)
	}
	body := fmt.Sprintf(`{"sessionId":"first","runtimeId":"grok","sourceCwd":%q,"copyMode":"dirty"}`, first)
	if rec := postJSON(t, s, capri.WorktreeResumePath, strings.Replace(body, "grok", "other", 1)); rec.Code != 404 {
		t.Fatal(rec.Code, rec.Body)
	}
	params := recordedParams(t, s, record, capri.WorktreeResumePath, body, "_x.ai/git/worktree/resume_session")
	if b.ActiveSessionID() != "second" || params["sessionId"] != "first" || params["sourceCwd"] != first {
		t.Fatal(params)
	}
	if rec := postJSON(t, s, capri.WorktreeResumePath, strings.Replace(body, first, second, 1)); rec.Code != 404 {
		t.Fatal(rec.Code, rec.Body)
	}
	s.cfg.WorkspaceReadOnly = true
	if rec := postJSON(t, s, capri.WorktreeResumePath, body); rec.Code != 403 {
		t.Fatal(rec.Code, rec.Body)
	}
	rewind := fmt.Sprintf(`{"sessionId":"first","runtimeId":"grok","cwd":%q,"action":"execute","mode":"all","confirmed":true,"entryId":"point","previewId":"preview"}`, first)
	if rec := postJSON(t, s, capri.RewindPath, rewind); rec.Code != 403 {
		t.Fatal(rec.Code, rec.Body)
	}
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
	if fork["includesTurn"] != false || clone["includesTurn"] != nil || fork["text"] != "hello" ||
		fork["sessionId"] != "branches_fork" || clone["sessionId"] != "branches_clone" ||
		host.SessionStateOf("branches_fork") == nil || host.SessionStateOf("branches_clone").Title != "source name" || driver.peer != peer {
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
