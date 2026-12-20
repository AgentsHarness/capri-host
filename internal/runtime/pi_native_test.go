package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/pi"
	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/server"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// The test controls when Pi writes the file relative to its RPC events.
type piHistoryDriver struct {
	pi.Driver
	path string
	peer *testPeer
}

func (d *piHistoryDriver) Open(_ context.Context, opts protocol.OpenOptions, sink protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	d.peer = &testPeer{opened: opts, done: make(chan struct{}), emit: sink.Emit}
	return d.peer, protocol.OpenResult{NativeID: opts.ID, File: d.path}, nil
}

func TestPiIdleKeepsUnwrittenHistory(t *testing.T) {
	dir := t.TempDir()
	driver := &piHistoryDriver{Driver: pi.Driver{Bin: "fixture"}, path: filepath.Join(dir, "native.jsonl")}
	host := newTestManager(dir, driver)
	defer host.Shutdown()
	id := createForTest(t, host, "pi", dir)
	current, _ := host.lookup(id)
	sendForTest(t, host, id, "shell")
	driver.peer.emit(protocol.Event{Type: protocol.Done})
	if current.evict(time.Now()) {
		t.Fatal("released the only copy of the shell history")
	}
	page, err := host.SessionUpdates(t.Context(), id, dir)
	if err != nil || !slices.Equal(page.PromptPreviews, []string{"shell"}) {
		t.Fatal(page.PromptPreviews, err)
	}
	sendForTest(t, host, id, "first chat")
	if err := os.WriteFile(driver.path, []byte(`{"type":"session","id":"`+id+`"}`+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	driver.peer.emit(protocol.Event{Type: protocol.Done})
	if !current.evict(time.Now()) {
		t.Fatal("peer still pinned after Pi wrote its history")
	}
}

func TestPiUsesNativeTranscriptOnly(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	driver := &piHistoryDriver{Driver: pi.Driver{Bin: "fixture"}, path: filepath.Join(t.TempDir(), "native.jsonl")}
	host := newTestManager(dir, driver)
	t.Cleanup(host.Shutdown)
	id := createForTest(t, host, "pi", dir)
	index := filepath.Join(host.dir, id+".json")
	shadow := filepath.Join(host.dir, id+".jsonl")
	checkDisk := func() {
		t.Helper()
		if _, err := os.Stat(shadow); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("host wrote a second transcript", err)
		}
		raw, err := os.ReadFile(index)
		if err != nil || bytes.Contains(raw, []byte("private")) {
			t.Fatal("prompt or response leaked into the index", string(raw), err)
		}
	}
	checkPage := func(m *Manager, answer string, prompts ...string) {
		t.Helper()
		page, err := m.SessionUpdates(ctx, id, dir)
		raw, _ := json.Marshal(page.Updates)
		if err != nil || !slices.Equal(page.PromptPreviews, prompts) || bytes.Count(raw, []byte(answer)) != 1 || bytes.Contains(raw, []byte("obsolete")) {
			t.Fatalf("unexpected replay %s, %v", raw, err)
		}
	}
	sendForTest(t, host, id, "private question")
	driver.peer.emit(protocol.Event{Type: protocol.Thought, Text: "private thought"})
	driver.peer.emit(protocol.Event{Type: protocol.Text, Text: "private stream"})
	checkPage(host, "private stream", "private question")
	checkDisk()
	header, _ := json.Marshal(map[string]any{"type": "session", "id": id, "cwd": dir})
	native := string(header) + `
{"type":"message","id":"u1","message":{"role":"user","content":"private question"}}
{"type":"message","id":"a1","parentId":"u1","message":{"role":"assistant","content":"private native reply","usage":{"input":7,"totalTokens":7}}}
`
	write := func() {
		t.Helper()
		if err := os.WriteFile(driver.path, []byte(native), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write()
	checkPage(host, "private stream", "private question")
	driver.peer.emit(protocol.Event{Type: protocol.Done})
	checkPage(host, "private native reply", "private question")
	checkDisk()
	if stats, err := host.SessionStats(ctx, dir, id); err != nil || stats.Turns != 1 {
		t.Fatal(stats, err)
	}
	native += `{"type":"message","id":"u2","parentId":"a1","message":{"role":"user","content":"terminal"}}
{"type":"message","id":"a2","parentId":"u2","message":{"role":"assistant","content":"terminal reply","usage":{"input":12,"totalTokens":12}}}
`
	write()
	checkPage(host, "terminal reply", "private question", "terminal")
	if stats, err := host.SessionStats(ctx, dir, id); err != nil || stats.Turns != 2 || stats.Context.Used == nil || *stats.Context.Used != 12 {
		t.Fatal(stats, err)
	}
	previous := driver.peer
	sendForTest(t, host, id, "private next")
	if driver.peer == previous || !driver.peer.opened.RequireFile {
		t.Fatal("continued from an outdated peer")
	}
	native += `{"type":"message","id":"u3","parentId":"a2","message":{"role":"user","content":"private next"}}
{"type":"message","id":"a3","parentId":"u3","message":{"role":"assistant","content":"final reply"}}
`
	write()
	driver.peer.emit(protocol.Event{Type: protocol.Text, Text: "streaming next"})
	checkPage(host, "streaming next", "private question", "terminal", "private next")
	driver.peer.emit(protocol.Event{Type: protocol.Done})
	host.Shutdown()
	checkDisk()

	// Legacy host deltas must neither mask nor duplicate native history.
	old := []byte(`{"params":{"update":{"sessionUpdate":"agent_message_chunk","content":{"text":"obsolete"}}}}` + "\n")
	if err := os.WriteFile(shadow, old, 0600); err != nil {
		t.Fatal(err)
	}
	restored := newTestManager(dir, driver)
	defer restored.Shutdown()
	checkPage(restored, "final reply", "private question", "terminal", "private next")
	if state := restored.SessionStateOf(id); state == nil || state.Title != "private question" {
		t.Fatal("title not recovered from Pi", state)
	}
	// A different host with only the native directory can reconstruct the ID.
	driver.SessionsDir = filepath.Dir(driver.path)
	other := t.TempDir()
	discovered := newTestManager(other, driver)
	defer discovered.Shutdown()
	checkPage(discovered, "final reply", "private question", "terminal", "private next")
	if _, err := discovered.SessionDelete(ctx, id); err != nil {
		t.Fatal(err)
	}
	restarted := newTestManager(other, driver)
	defer restarted.Shutdown()
	if raw, err := os.ReadFile(driver.path); restarted.HasSession(id) || err != nil || string(raw) != native {
		t.Fatal("hidden session reappeared or its Pi file changed", err)
	}
}

func TestPiPermanentDeletion(t *testing.T) {
	dir, native := t.TempDir(), t.TempDir()
	driver := &piHistoryDriver{Driver: pi.Driver{Bin: "fixture", SessionsDir: native}, path: filepath.Join(native, "chat.jsonl")}
	host := newTestManager(dir, driver)
	t.Cleanup(host.Shutdown)
	id := createForTest(t, host, "pi", dir)
	request := capri.ArchiveChange{Target: capri.Target{SessionID: id, Cwd: dir}, RuntimeID: "pi", Action: capri.DeleteVisibleSession}
	remove := func() error {
		_, err := host.ChangeArchive(t.Context(), request)
		return err
	}
	sendForTest(t, host, id, "busy")
	if err := remove(); !errors.Is(err, protocol.ErrBusy) {
		t.Fatal(err)
	}
	write := func(sessionID string) {
		t.Helper()
		header, _ := json.Marshal(map[string]string{"type": "session", "id": sessionID, "cwd": dir})
		if err := os.WriteFile(driver.path, append(header, '\n'), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(id)
	driver.peer.emit(protocol.Event{Type: protocol.Done})
	index := filepath.Join(host.dir, id+".json")
	legacy := filepath.Join(host.dir, id+".jsonl")
	if err := os.WriteFile(legacy, []byte("old transcript"), 0600); err != nil {
		t.Fatal(err)
	}
	write("different-session")
	if err := remove(); !errors.Is(err, protocol.ErrConflict) || !host.HasSession(id) {
		t.Fatal("replaced file accepted", err)
	}
	for _, path := range []string{index, legacy, driver.path} {
		if _, err := os.Stat(path); err != nil {
			t.Fatal(err)
		}
	}
	write(id)
	if err := remove(); err != nil || host.HasSession(id) {
		t.Fatal(err)
	}
	for _, path := range []string{index, legacy, driver.path, filepath.Join(host.dir, id+".hidden")} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatal("unexpected file after permanent deletion", path, err)
		}
	}
	restarted := newTestManager(dir, driver)
	defer restarted.Shutdown()
	if restarted.HasSession(id) {
		t.Fatal("deleted Pi session reappeared")
	}
}

// stdio.Spawn normally inherits host credentials. Give these offline tests
// an explicit environment, including when the live peer reopens a child.
func isolatedPi(t *testing.T, bin, dir, agent, native string) pi.Driver {
	t.Helper()
	if !filepath.IsAbs(bin) {
		t.Fatal("expected an absolute Pi binary path")
	}
	wrapper := filepath.Join(dir, "pi-offline")
	script := `#!/bin/sh
exec /usr/bin/env -i PATH="$PI_TEST_BIN_DIR:/usr/bin:/bin" HOME="$PI_TEST_HOME" PI_OFFLINE=1 PI_CODING_AGENT_DIR="$PI_TEST_AGENT" PI_CODING_AGENT_SESSION_DIR="$PI_TEST_NATIVE" DO_NOT_TRACK=1 HTTPS_PROXY=http://127.0.0.1:1 HTTP_PROXY=http://127.0.0.1:1 NO_PROXY=127.0.0.1 "$CAPRI_TEST_PI_BIN" "$@"
`
	if err := os.WriteFile(wrapper, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	return pi.Driver{Bin: wrapper, SessionsDir: native, Env: []string{"PI_TEST_BIN_DIR=" + filepath.Dir(bin), "PI_TEST_HOME=" + dir, "PI_TEST_AGENT=" + agent, "PI_TEST_NATIVE=" + native}}
}

// Explicit opt-in: use the real RPC binary but no real user settings or LLM.
func piBranchRequest(id, action, entry string) capri.BranchRequest {
	return capri.BranchRequest{Target: capri.Target{SessionID: id}, RuntimeID: "pi", Action: action, EntryID: entry}
}

func TestPiNativeSessionOperations(t *testing.T) {
	bin := os.Getenv("CAPRI_TEST_PI_BIN")
	if bin == "" {
		t.Skip("set CAPRI_TEST_PI_BIN to the Pi executable")
	}
	dir := t.TempDir()
	native := filepath.Join(dir, "native")
	agent := filepath.Join(dir, "agent")
	write := func(path, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	read := func(path string) []byte {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	write(filepath.Join(agent, "settings.json"), `{"defaultProvider":"offline-test","defaultModel":"fixture","compaction":{"keepRecentTokens":1}}`)
	write(filepath.Join(agent, "models.json"), `{"providers":{"offline-test":{"baseUrl":"http://127.0.0.1:1/v1","api":"openai-completions","apiKey":"fixture","models":[{"id":"fixture","contextWindow":64000}]}}}`)
	write(filepath.Join(agent, "skills", "verify", "SKILL.md"), "---\nname: verify\ndescription: Verify locally\n---\nprivate skill body")
	write(filepath.Join(agent, "prompts", "daily.md"), "---\ndescription: Daily report\n---\nprivate prompt body")
	write(filepath.Join(agent, "extensions", "summary.js"), `import { writeFileSync } from "node:fs";
	export default function(pi) {
		pi.registerCommand("inspect", { description: "Inspect", handler: async (args) => {
			writeFileSync(process.env.PI_CODING_AGENT_DIR + "/received", args);
		} });
		pi.on("session_before_compact", async ({ customInstructions, preparation }) => ({
			compaction: { summary: customInstructions, firstKeptEntryId: preparation.firstKeptEntryId, tokensBefore: preparation.tokensBefore }
		}));
	}`)
	path := filepath.Join(native, "original.jsonl")
	cwd, _ := json.Marshal(dir)
	write(path, `{"type":"session","version":3,"id":"original","cwd":`+string(cwd)+`,"timestamp":"2026-01-01T00:00:00Z"}
{"type":"thinking_level_change","id":"settings","parentId":null,"thinkingLevel":"off"}
{"type":"message","id":"u1","parentId":"settings","message":{"role":"user","content":"first question","timestamp":100}}
{"type":"message","id":"a1","parentId":"u1","message":{"role":"assistant","content":[{"type":"text","text":"first reply"}],"model":"fixture","provider":"offline-test","api":"openai-completions","stopReason":"stop","timestamp":200,"usage":{"input":30,"output":10,"totalTokens":40,"cacheRead":0,"cacheWrite":0,"cost":{"total":0}}}}
{"type":"message","id":"u2","parentId":"a1","message":{"role":"user","content":"next question","timestamp":300}}
{"type":"message","id":"a2","parentId":"u2","message":{"role":"assistant","content":[{"type":"text","text":"next reply"}],"model":"fixture","provider":"offline-test","api":"openai-completions","stopReason":"stop","timestamp":400,"usage":{"input":100,"output":10,"totalTokens":110,"cacheRead":0,"cacheWrite":0,"cost":{"total":0}}}}
`)
	driver := isolatedPi(t, bin, dir, agent, native)
	cfg := Config{Dir: dir, Preferred: "pi"}
	host := New(cfg, driver)
	t.Cleanup(host.Shutdown)
	ctx := t.Context()
	id := driver.Discover()[0].ID
	if _, err := host.RenameSession(ctx, id, "  Native\r\nTitle  "); err != nil {
		t.Fatal(err)
	}
	before := read(path)
	if host.SessionStateOf(id).Title != "Native Title" || !bytes.Contains(before, []byte(`"name":"Native Title"`)) {
		t.Fatal("native title not persisted")
	}
	branch := func(action, entry string) capri.BranchResult {
		t.Helper()
		result, err := host.Branch(ctx, piBranchRequest(id, action, entry))
		if err != nil {
			t.Fatalf("%s %s: %v", action, entry, err)
		}
		if !bytes.Equal(before, read(path)) {
			t.Fatalf("%s wrote to the source history", action)
		}
		return result
	}
	list := branch("list", "").Messages
	if len(list) != 2 || list[1].EntryID != "u2" {
		t.Fatal(list)
	}
	if tree := branch("tree", ""); len(tree.Tree) < 5 || tree.Tree[0].EntryID != "settings" || tree.LeafID == nil || !tree.Tree[len(tree.Tree)-1].Leaf {
		t.Fatal(tree)
	}
	clone := branch("clone", "").SessionID
	fork := branch("fork", "u2")
	first := branch("fork", "u1")
	if fork.Text == nil || *fork.Text != "next question" || first.Text == nil || *first.Text != "first question" || len(host.AgentProcesses()) != 1 {
		t.Fatal(fork, first, host.AgentProcesses())
	}
	for _, discovered := range driver.Discover() {
		if !host.HasSession(discovered.ID) {
			t.Fatalf("discovery disagrees with host: %s %s", discovered.ID, discovered.Cwd)
		}
		if discovered.ID != id {
			var header map[string]any
			line, _, _ := bytes.Cut(read(discovered.File), []byte("\n"))
			if json.Unmarshal(line, &header) != nil || header["parentSession"] != path {
				t.Fatal("lost native parent link", header)
			}
		}
	}
	if _, err := host.Branch(ctx, piBranchRequest(id, "fork", "missing")); !errors.Is(err, protocol.ErrInvalid) || !bytes.Equal(before, read(path)) {
		t.Fatal("invalid fork changed the source")
	}
	if stats, err := host.SessionStats(ctx, dir, id); err != nil || stats.Context == nil || stats.Context.Used == nil || *stats.Context.Used == 0 {
		t.Fatal("expected pre-compaction usage", stats, err)
	}
	events, unsubscribe := host.Subscribe()
	defer unsubscribe()
	body, _ := json.Marshal(map[string]string{"sessionId": id, "customInstructions": "preserve names"})
	req := httptest.NewRequestWithContext(ctx, "POST", "http://127.0.0.1"+capri.CompactPath, bytes.NewReader(body))
	rec := httptest.NewRecorder()
	server.New(config.Config{}, host).Handler().ServeHTTP(rec, req)
	var reply struct {
		OK     bool
		Result struct{ Summary string }
	}
	if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &reply) != nil || !reply.OK || reply.Result.Summary != "preserve names" || !bytes.Contains(read(path), []byte(`"type":"compaction"`)) {
		t.Fatal("compact", rec.Code, rec.Body)
	}
	if state := host.SessionStateOf(id); state.Busy || state.Context == nil || state.Context.Used != nil || state.Context.Size != 64000 {
		t.Fatal("live context not reset", state)
	}
	if _, err := host.CompactSession(ctx, id, ""); err == nil || host.SessionStateOf(id).Busy {
		t.Fatal("repeat compaction must fail and clear busy", err)
	}
	var compactions []string
	for len(compactions) < 4 {
		select {
		case event := <-events:
			switch event["type"] {
			case "auto_compact_started", "auto_compact_completed", "auto_compact_failed":
				compactions = append(compactions, event["type"].(string))
			}
		case <-time.After(2 * time.Second):
			t.Fatal("missing live compaction events", compactions)
		}
	}
	if !slices.Equal(compactions, []string{"auto_compact_started", "auto_compact_completed", "auto_compact_started", "auto_compact_failed"}) {
		t.Fatal(compactions)
	}
	page, err := host.SessionUpdates(ctx, id, dir)
	history, _ := json.Marshal(page.Updates)
	if err != nil || bytes.Count(history, []byte(`"sessionUpdate":"auto_compact_completed"`)) != 1 {
		t.Fatal("unexpected native compaction history", string(history), err)
	}
	if _, err := os.Stat(filepath.Join(dir, "sessions", id+".jsonl")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("duplicate Pi history", err)
	}
	host.Shutdown()
	restored := New(cfg, driver)
	defer restored.Shutdown()
	if len(restored.all()) != 4 {
		t.Fatal("missing or duplicate sessions after discovery", len(restored.all()))
	}
	children := []struct {
		id    string
		turns int
	}{{clone, 2}, {fork.SessionID, 1}, {first.SessionID, 0}}
	for _, child := range children {
		page, err := restored.SessionUpdates(ctx, child.id, dir)
		if err != nil || len(page.PromptPreviews) != child.turns {
			t.Fatal(child.id, page.PromptPreviews, err)
		}
		if _, err := restored.RenameSession(ctx, child.id, "child"); err != nil {
			t.Fatalf("cannot independently resume %s: %v", child.id, err)
		}
	}
	details, err := restored.SessionDetails(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	window := details.(capri.Details).Context
	if window == nil || window.Used != nil || window.Total != 64000 || window.CompactionCount == nil || *window.CompactionCount != 1 || bytes.Contains(read(path), []byte(`"name":"child"`)) {
		t.Fatal("invalid source after restart", window)
	}

	// The oldest child has a real transcript. A named draft only has an ID.
	checkReopen := func(sid string, prompts ...string) {
		t.Helper()
		current, _ := restored.lookup(sid)
		current.mu.Lock()
		old, record := current.peer, current.record
		current.mu.Unlock()
		pid := old.(interface{ AgentPID() int }).AgentPID()
		if pid <= 0 || len(restored.AgentProcesses()) != 3 {
			t.Fatal("expected three live Pi processes", restored.AgentProcesses())
		}
		restored.collectIdle(ctx, 15*time.Minute)
		select {
		case <-old.Done():
		default:
			t.Fatal("oldest Pi process still running", pid)
		}
		page, err := restored.SessionUpdates(ctx, sid, dir)
		if err != nil || !slices.Equal(page.PromptPreviews, prompts) || len(restored.AgentProcesses()) != 2 {
			t.Fatal("unexpected history or process count after eviction", page.PromptPreviews, restored.AgentProcesses(), err)
		}
		commands, err := restored.SessionCommands(ctx, sid)
		if err != nil {
			t.Fatal("failed to reopen Pi session", err)
		}
		for token, source := range map[string]string{"/skill:verify": "skill", "/daily": "prompt", "/inspect": "extension"} {
			if !slices.ContainsFunc(commands, func(c protocol.Command) bool { return c.Invocation == token && c.Source == source }) {
				t.Fatalf("missing %s in %+v", token, commands)
			}
		}
		raw, _ := json.Marshal(commands)
		if bytes.Contains(raw, []byte(dir)) || bytes.Contains(raw, []byte("private")) {
			t.Fatal("private source in command metadata", string(raw))
		}
		current.mu.Lock()
		defer current.mu.Unlock()
		reopened := current.peer.(interface{ AgentPID() int }).AgentPID()
		if reopened <= 0 || reopened == pid || current.record.NativeID != record.NativeID ||
			current.record.Title != record.Title || record.Persisted && current.record.File != record.File {
			t.Fatal("unexpected Pi identity after reopening", pid, reopened, record, current.record)
		}
	}
	checkReopen(clone, "first question", "next question")
	restored.collectIdle(ctx, 15*time.Minute)
	draft := createForTest(t, restored, "pi", dir)
	if _, err := restored.RenameSession(ctx, draft, "draft"); err != nil {
		t.Fatal(err)
	}
	for _, sid := range []string{clone, first.SessionID} {
		if _, err := restored.ResumeSession(ctx, sid, dir); err != nil {
			t.Fatal(err)
		}
	}
	checkReopen(draft)
	commands, stop := restored.Subscribe()
	defer stop()
	const args = `--env "one  two" 中文`
	sendForTest(t, restored, draft, "/inspect "+args)
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev := <-commands:
			if ev["sessionId"] != draft {
				continue
			}
			switch ev["type"] {
			case "error":
				t.Fatal(ev)
			case "done":
				if got := string(read(filepath.Join(agent, "received"))); got != args {
					t.Fatalf("Pi received %q, want %q", got, args)
				}
				return
			}
		case <-deadline:
			t.Fatal("Pi command did not complete")
		}
	}
}

func TestPiNativeBranchBoundaries(t *testing.T) {
	bin := os.Getenv("CAPRI_TEST_PI_BIN")
	if bin == "" {
		t.Skip("set CAPRI_TEST_PI_BIN to run the isolated native test")
	}
	dir := t.TempDir()
	native, agent := filepath.Join(dir, "native"), filepath.Join(dir, "agent")
	for _, path := range []string{native, agent} {
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	driver := isolatedPi(t, bin, dir, agent, native)
	path := filepath.Join(native, "source.jsonl")
	var raw bytes.Buffer
	enc := json.NewEncoder(&raw)
	type row = map[string]any
	add := func(v row) {
		t.Helper()
		if err := enc.Encode(v); err != nil {
			t.Fatal(err)
		}
	}
	add(row{"type": "session", "version": 3, "id": "native", "cwd": dir, "timestamp": "2026-01-01T00:00:00Z"})
	var parent any
	texts := []string{"same", "first", "same", "second", "last", "third"}
	for i, id := range []string{"u1", "a1", "u2", "a2", "u3", "a3"} {
		if i == 4 {
			add(row{"type": "compaction", "id": "compact", "parentId": parent, "firstKeptEntryId": "u2", "summary": "earlier", "tokensBefore": 80})
			parent = "compact"
		}
		msg := row{"role": "user", "content": texts[i], "timestamp": i + 1}
		if i%2 != 0 {
			msg = row{"role": "assistant", "content": []row{{"type": "text", "text": texts[i]}}, "timestamp": i + 1, "model": "fixture", "provider": "offline", "api": "openai-completions", "stopReason": "stop", "usage": row{"totalTokens": 20, "input": 10, "output": 10, "cacheRead": 0, "cacheWrite": 0, "cost": row{"total": 0}}}
		}
		add(row{"type": "message", "id": id, "parentId": parent, "message": msg})
		parent = id
	}
	if err := os.WriteFile(path, raw.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	cfg := Config{Dir: dir, Preferred: "pi"}
	host := New(cfg, driver)
	defer host.Shutdown()
	ctx, id := t.Context(), driver.Discover()[0].ID
	page, err := host.SessionUpdates(ctx, id, dir, capri.SessionUpdatesOpts{TurnIndex: new(1)})
	if err != nil || len(page.PromptStarts) != 3 || page.Updates[0].(row)["branchEntryId"] != "u3" {
		t.Fatal(page, err)
	}
	for _, entry := range []string{"", "a2", "missing", "compact"} {
		if _, err := host.Branch(ctx, piBranchRequest(id, "fork", entry)); err == nil {
			t.Fatal(entry)
		}
	}
	tree, err := host.Branch(ctx, piBranchRequest(id, "tree", ""))
	if err != nil || tree.LeafID == nil || *tree.LeafID != "a3" {
		t.Fatal(tree, err)
	}
	list, err := host.Branch(ctx, piBranchRequest(id, "list", ""))
	if err != nil || len(list.Messages) != 3 {
		t.Fatal(list, err)
	}
	expected := map[string]int{id: 6}
	for i, entry := range []string{"u1", "u2", "u3", ""} {
		action := "fork"
		if entry == "" {
			action = "clone"
		}
		child, err := host.Branch(ctx, piBranchRequest(id, action, entry))
		if err != nil || child.Warning != "" || i < 3 && (child.Text == nil || *child.Text != texts[i*2]) || i == 3 && child.Text != nil {
			t.Fatal(entry, child, err)
		}
		expected[child.SessionID] = i * 2
		if after, err := os.ReadFile(path); err != nil || !bytes.Equal(after, raw.Bytes()) {
			t.Fatal("source changed", err)
		}
	}
	host.Shutdown()
	restored := New(cfg, driver)
	defer restored.Shutdown()
	if len(restored.all()) != 5 {
		t.Fatal(len(restored.all()))
	}
	for sid, count := range expected {
		page, err := restored.SessionUpdates(ctx, sid, dir)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, v := range page.Updates {
			update := v.(row)["params"].(row)["update"].(row)
			if c, ok := update["content"].(row); ok {
				got = append(got, c["text"].(string))
			}
		}
		if !slices.Equal(got, texts[:count]) {
			t.Fatal(sid, count, got)
		}
		if _, err := restored.ResumeSession(ctx, sid, dir); err != nil {
			t.Fatal(err)
		}
	}
	// A snapshot migration may create IDs. Those are good for checking a
	// complete copy, never for choosing a node in the unchanged v1 file.
	legacyPath := filepath.Join(native, "legacy.jsonl")
	legacy := []byte(fmt.Sprintf(`{"type":"session","version":1,"id":"legacy","cwd":%q}
{"type":"message","message":{"role":"user","content":"legacy message","timestamp":1}}
`, dir))
	if err := os.WriteFile(legacyPath, legacy, 0600); err != nil {
		t.Fatal(err)
	}
	old, err := driver.Describe(protocol.HistorySource{File: legacyPath})
	if err != nil {
		t.Fatal(err)
	}
	legacyRows, err := driver.History(ctx, old.HistorySource)
	if err != nil || len(legacyRows) != 1 || legacyRows[0]["branchEntryId"] != nil || legacyRows[0]["params"].(row)["update"].(row)["content"].(row)["text"] != "legacy message" {
		t.Fatal("legacy replay must preserve text without inventing a locator", legacyRows, err)
	}
	if _, err := driver.Branch(ctx, old.HistorySource, "fork", "ephemeral"); !errors.Is(err, protocol.ErrConflict) {
		t.Fatal(err)
	}
	copy, err := driver.Branch(ctx, old.HistorySource, "clone", "")
	if err != nil || copy.Session == nil {
		t.Fatal(copy, err)
	}
	rows, err := driver.History(ctx, copy.Session.HistorySource)
	if err != nil || len(rows) == 0 || rows[0]["branchEntryId"] == nil {
		t.Fatal(rows, err)
	}
	if after, err := os.ReadFile(legacyPath); err != nil || !bytes.Equal(after, legacy) {
		t.Fatal("migrated original v1 history", err)
	}
}
