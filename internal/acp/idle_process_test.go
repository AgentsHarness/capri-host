package acp

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// Run the test binary as a real stdio child. Block between EOF and exit so
// a caller can deterministically arrive during Grok's cleanup window.
func TestMain(m *testing.M) {
	dir := os.Getenv("CAPRI_IDLE_TEST_DIR")
	if dir == "" || !slices.Equal(os.Args[1:], []string{"agent", "stdio"}) {
		os.Exit(m.Run())
	}
	in, out := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	var loads int
	var loaded bool
	var mode string
	for {
		var msg map[string]any
		if in.Decode(&msg) != nil {
			break
		}
		params, _ := msg[kParams].(map[string]any)
		result := map[string]any{}
		switch msg[kMethod] {
		case "initialize":
			result["authMethods"] = []any{map[string]any{kID: "test"}}
		case "session/new":
			result[kSessionID] = "sess-1"
		case "session/load":
			loads++
			loaded = params[kSessionID] == "sess-1" && params["cwd"] == "/ws"
			meta, _ := params[kMeta].(map[string]any)
			mode = permissionModeFromParams(map[string]any{"auto_mode": meta["autoMode"], "yolo_mode": meta["yoloMode"]})
		case "session/prompt":
			result[kMeta] = map[string]any{"loaded": loaded, "loads": loads, "mode": mode, "pid": os.Getpid()}
		}
		if msg[kID] != nil {
			_ = out.Encode(map[string]any{kJSONRPC: "2.0", kID: msg[kID], kResult: result})
		}
	}
	_ = os.WriteFile(filepath.Join(dir, "eof"), []byte("eof"), 0600)
	for {
		if _, err := os.Stat(filepath.Join(dir, "exit")); err == nil {
			os.Exit(0)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func idleAgent(t *testing.T) (*Bridge, string) {
	t.Helper()
	dir := t.TempDir()
	b := NewBridge(GrokConfig{Bin: os.Args[0], GrokHome: dir, LastSessionFile: filepath.Join(dir, "last.json"),
		SpawnEnv: []string{"CAPRI_IDLE_TEST_DIR=" + dir}, ResidentCap: -1, GrokProcessIdleTimeout: 15 * time.Minute})
	t.Cleanup(b.Shutdown)
	if err := b.NewSession(t.Context(), SessionConfig{Cwd: "/ws"}); err != nil {
		t.Fatal(err)
	}
	return b, dir
}

func allowIdleExit(t *testing.T, dir string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "exit"), nil, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestIdleProcessRestoreDuringStop(t *testing.T) {
	b, dir := idleAgent(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	const sid = "sess-1"
	writeSessionFile(t, dir, "/ws", sid, []string{histEnvelope(sid, 1, 1000000, msgUserChunk("before"))})
	if _, err := b.SetPermissionMode(ctx, "auto"); err != nil {
		t.Fatal(err)
	}
	done := b.SessionDone(sid)
	events, unsubscribe := b.Subscribe()
	defer unsubscribe()
	b.mu.Lock()
	oldPID := b.cmd.Process.Pid
	b.mu.Unlock()
	now := time.Now()
	b.sweepIdleProcess(ctx, now.Add(14*time.Minute))
	if len(b.AgentProcesses()) != 1 {
		t.Fatal("stopped before deadline")
	}
	go b.sweepIdleProcess(ctx, now.Add(15*time.Minute))
	waitForFile(t, filepath.Join(dir, "eof"))
	cancelled, stop := context.WithCancel(ctx)
	stop()
	if err := b.Boot(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled stop waiter: %v", err)
	}
	type reply struct {
		meta map[string]any
		err  error
	}
	replies := make(chan reply, 2)
	for range 2 {
		go func() {
			_, meta, err := b.PromptWithOpts(ctx, sid, []ContentBlock{{kType: "text", kText: "next"}}, PromptOpts{})
			replies <- reply{meta, err}
		}()
	}
	select {
	case got := <-replies:
		t.Fatalf("prompt finished before old process exited: %+v", got)
	case <-time.After(50 * time.Millisecond):
	}
	allowIdleExit(t, dir)
	for range 2 {
		got := <-replies
		if toInt64(got.meta["loads"]) != 1 || got.err != nil || got.meta["loaded"] != true || got.meta["mode"] != "auto" || toInt64(got.meta["pid"]) == int64(oldPID) {
			t.Fatalf("prompt on replacement process: %+v", got)
		}
	}
	if b.SessionDone(sid) != done || b.Snapshot().PermissionMode != "auto" {
		t.Fatal("attachment or permission lost")
	}
	select {
	case <-done:
		t.Fatal("closed attachment")
	default:
	}
	for len(events) > 0 {
		if ev := <-events; ev["action"] == "restart-agent" || ev[kType] == kError {
			t.Fatalf("reported idle exit as failure: %v", ev)
		}
	}
}

func TestIdleResumeWaitsForPrompt(t *testing.T) {
	b, dir := idleAgent(t)
	allowIdleExit(t, dir)
	const id = "sess-1"
	ctx := t.Context()
	writeSessionFile(t, dir, "/ws", id, []string{histEnvelope(id, 1, 1000000, msgUserChunk("before"))})
	b.sweepIdleProcess(ctx, time.Now().Add(15*time.Minute))
	waitForFile(t, filepath.Join(dir, "eof"))
	for range 2 {
		res, err := b.ResumeSession(ctx, id, "/ws", map[string]any{"autoMode": true})
		if err != nil || res["deferred"] != true || !b.SessionUnloaded(id) || len(b.AgentProcesses()) != 0 {
			t.Fatalf("history resumed the process: %v, %v", res, err)
		}
	}
	_, meta, err := b.PromptWithOpts(ctx, id, []ContentBlock{{kType: "text", kText: "next"}}, PromptOpts{})
	if err != nil || meta["loaded"] != true || meta["mode"] != "auto" || toInt64(meta["loads"]) != 1 {
		t.Fatal(meta, err)
	}
}

func TestIdleProcessRemainsStoppedUntilLoad(t *testing.T) {
	b, dir := idleAgent(t)
	allowIdleExit(t, dir)
	ctx := t.Context()
	const sid = "sess-1"
	writeSessionFile(t, dir, "/ws", sid, []string{histEnvelope(sid, 1, 1000000, msgUserChunk("before"))})
	b.sweepIdleProcess(ctx, time.Now().Add(15*time.Minute))
	waitForFile(t, filepath.Join(dir, "eof"))
	if status := b.Snapshot(); status.BootError != "" || !status.Ready || status.SessionID != sid || !b.HasSession(sid) {
		t.Fatalf("idle snapshot: %+v", status)
	}
	if id, cwd := b.loadLastSessionFile(); id != sid || cwd != "/ws" {
		t.Fatalf("lost last session: %q %q", id, cwd)
	}
	page, err := b.SessionUpdates(ctx, sid, "/ws")
	if err != nil || !slices.Equal(pageTexts(t, page), []string{"before"}) || len(b.AgentProcesses()) != 0 {
		t.Fatalf("idle history: %+v, err=%v, processes=%v", page, err, b.AgentProcesses())
	}
	if _, err := b.LoadSession(ctx, sid, "/ws"); err != nil || len(b.AgentProcesses()) != 1 {
		t.Fatalf("load did not wake Grok: %v", err)
	}
}

func TestIdleProcessWorkRestartsClock(t *testing.T) {
	cases := map[string]func(*Bridge, *SessionState){
		"turn":     func(_ *Bridge, s *SessionState) { s.Busy = true },
		"approval": func(_ *Bridge, s *SessionState) { s.AwaitingInput = true },
		"compact":  func(_ *Bridge, s *SessionState) { s.compact = &manualCompact{} },
		"observed": func(b *Bridge, _ *SessionState) { b.openTurnLocked("other", time.Now().UnixMilli()) },
		"queue": func(b *Bridge, _ *SessionState) {
			b.queueSnapshots = map[string]map[string]any{"other": {"entries": []any{"q"}}}
		},
		"goal": func(b *Bridge, _ *SessionState) {
			b.goal.runs = map[string]*goalRun{"other": {loopOn: true, g: &GoalState{Status: goalActive}}}
		},
		"task": func(_ *Bridge, s *SessionState) {
			s.backgroundTasks = []taskProbe{{status: "running", id: "t"}}
		},
		"tool": func(b *Bridge, _ *SessionState) {
			b.liveTools["other"] = &liveToolResolver{openCalls: []openCall{{id: "call"}}}
		},
		"rpc":       func(b *Bridge, _ *SessionState) { b.pending.Store("id", make(chan rpcResult, 1)) },
		"admission": func(b *Bridge, _ *SessionState) { b.processUsers++ },
	}
	for name, work := range cases {
		t.Run(name, func(t *testing.T) {
			b, dir := idleAgent(t)
			allowIdleExit(t, dir)
			b.mu.Lock()
			work(b, b.sessions["sess-1"])
			b.mu.Unlock()
			b.sweepIdleProcess(t.Context(), time.Now().Add(time.Hour))
			b.mu.Lock()
			defer b.mu.Unlock()
			if b.cmd == nil || b.stopping != nil || !b.idleSince.IsZero() {
				t.Fatal("active work did not prevent idle shutdown and reset the idle interval")
			}
		})
	}
}

func TestIdleCatalogPoll(t *testing.T) {
	b, dir := idleAgent(t)
	allowIdleExit(t, dir)
	ctx := t.Context()
	writeCatalogSummary(t, dir, "/ws", "sess-1", nil)
	deadline := time.Now().Add(15 * time.Minute)
	if _, _, _, err := b.ListSessions(ctx); err != nil {
		t.Fatal(err)
	}
	b.sweepIdleProcess(ctx, deadline)
	writeCatalogSummary(t, dir, "/ws", "sess-1", map[string]any{"generated_title": "external rename"})
	rows, _, _, err := b.ListSessions(ctx)
	if err != nil || len(rows) != 1 || rows[0].(map[string]any)[kTitle] != "external rename" {
		t.Fatalf("updated list: %v %v", rows, err)
	}
	if _, err := b.WorkspaceSummaries(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if len(b.AgentProcesses()) != 0 {
		t.Fatal("catalog poll kept Grok alive or woke it up")
	}
	if _, err := b.CloseSession(ctx, "sess-1"); err != nil || b.HasSession("sess-1") || len(b.AgentProcesses()) != 0 {
		t.Fatalf("closing an idle attachment should be local: %v", err)
	}
}

func TestIdleProcessDisabled(t *testing.T) {
	b, dir := idleAgent(t)
	allowIdleExit(t, dir)
	b.cfg.GrokProcessIdleTimeout = 0
	b.sweepIdleProcess(t.Context(), time.Now().Add(24*time.Hour))
	if len(b.AgentProcesses()) != 1 {
		t.Fatal("idle timeout disabled but Grok exited")
	}
}

func TestIdleProcessKillAfterGrace(t *testing.T) {
	b, dir := idleAgent(t)
	start := time.Now()
	b.sweepIdleProcess(t.Context(), start.Add(time.Hour))
	waitForFile(t, filepath.Join(dir, "eof"))
	if time.Since(start) < idleStopGrace || len(b.AgentProcesses()) != 0 || !b.HasSession("sess-1") {
		t.Fatal("unresponsive Grok should be reaped after the EOF grace period with its attachment intact")
	}
}

func TestIdleProcessUnexpectedExit(t *testing.T) {
	b, _ := idleAgent(t)
	events, unsubscribe := b.Subscribe()
	defer unsubscribe()
	b.mu.Lock()
	process := b.cmd.Process
	b.mu.Unlock()
	if err := process.Kill(); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev := <-events:
			if ev["action"] == "restart-agent" {
				if b.HasSession("sess-1") || b.Snapshot().Ready {
					t.Fatal("crash kept a stale attachment")
				}
				return
			}
		case <-deadline:
			t.Fatal("no restart event after unexpected process exit")
		}
	}
}

func TestIdleProcessTaskLifecycle(t *testing.T) {
	b, dir := idleAgent(t)
	allowIdleExit(t, dir)
	ctx := t.Context()
	b.handleXaiNotification("x.ai/task_backgrounded", map[string]any{kSessionID: "sess-1", "taskId": "bg"})
	b.sweepIdleProcess(ctx, time.Now().Add(time.Hour))
	if len(b.AgentProcesses()) != 1 {
		t.Fatal("stopped during a live task")
	}
	b.handleSessionUpdate(map[string]any{kSessionID: "sess-1", kUpdate: doneUpdate("bg", 0)})
	now := time.Now()
	b.sweepIdleProcess(ctx, now.Add(14*time.Minute))
	if len(b.AgentProcesses()) != 1 {
		t.Fatal("did not allow a fresh interval after task completion")
	}
	b.sweepIdleProcess(ctx, now.Add(15*time.Minute))
	if len(b.AgentProcesses()) != 0 {
		t.Fatal("finished task kept process alive")
	}
}

func TestReplayAndActivityDoNotSpawnGrok(t *testing.T) {
	dir := t.TempDir()
	const id = "sess-1"
	writeSessionFile(t, dir, "/ws", id, []string{histEnvelope(id, 1, 1000000, msgUserChunk("before"))})
	b := NewBridge(GrokConfig{Bin: os.Args[0], GrokHome: dir, LastSessionFile: filepath.Join(dir, "last.json"),
		SpawnEnv: []string{"CAPRI_IDLE_TEST_DIR=" + dir}, ResidentCap: -1, GrokProcessIdleTimeout: 15 * time.Minute})
	t.Cleanup(b.Shutdown)
	allowIdleExit(t, dir)
	ctx := t.Context()

	res, err := b.ResumeSession(ctx, id, "/ws/", map[string]any{"autoMode": true})
	if err != nil || res["deferred"] != true || !b.SessionUnloaded(id) || len(b.AgentProcesses()) != 0 {
		t.Fatalf("cold replay resumed the process: %v, %v", res, err)
	}
	page, err := b.SessionUpdates(ctx, id, "/ws")
	if err != nil || !slices.Equal(pageTexts(t, page), []string{"before"}) || len(b.AgentProcesses()) != 0 {
		t.Fatalf("local replay spawned process: %+v, err=%v, processes=%v", page, err, b.AgentProcesses())
	}
	src := protocol.HistorySource{ID: id, NativeID: id, Cwd: "/ws"}
	if tasks, err := b.ActivityTasks(ctx, src); err != nil || tasks.Partial || len(tasks.Items) != 0 {
		t.Fatalf("unloaded ActivityTasks = %+v, %v", tasks, err)
	}
	if agents, err := b.ActivitySubagents(ctx, src); err != nil || agents.Partial || len(agents.Items) != 0 {
		t.Fatalf("unloaded ActivitySubagents = %+v, %v", agents, err)
	}
	if _, err := b.ActivityLog(ctx, src, "missing"); !errors.Is(err, protocol.ErrNotFound) {
		t.Fatalf("unloaded ActivityLog err = %v, want ErrNotFound", err)
	}
	if terms, err := b.ListTerminals(id, "/ws"); err != nil || len(terms) != 0 {
		t.Fatalf("unloaded ListTerminals = %+v, %v", terms, err)
	}
	if unloaded, err := b.CheckUnloadedSession(id, "/ws"); err != nil || !unloaded {
		t.Fatalf("unloaded CheckUnloadedSession = %v, %v", unloaded, err)
	}
	if _, err := b.CheckUnloadedSession(id, "/other"); !errors.Is(err, protocol.ErrNotFound) {
		t.Fatalf("mismatched cwd CheckUnloadedSession err = %v, want ErrNotFound", err)
	}
	if len(b.AgentProcesses()) != 0 {
		t.Fatalf("activity queries after replay spawned Grok: %v", b.AgentProcesses())
	}
	// Sending a new message is what wakes Grok and loads the session.
	_, meta, err := b.PromptWithOpts(ctx, id, []ContentBlock{{kType: "text", kText: "next"}}, PromptOpts{})
	if err != nil || meta["loaded"] != true || meta["mode"] != "auto" || toInt64(meta["loads"]) != 1 || len(b.AgentProcesses()) != 1 {
		t.Fatalf("prompt after deferred replay: meta=%+v, err=%v, processes=%v", meta, err, b.AgentProcesses())
	}
}

func TestImplicitEnsureResidentDoesNotBroadcastLoadBoundary(t *testing.T) {
	dir := t.TempDir()
	const id = "sess-1"
	writeSessionFile(t, dir, "/ws", id, []string{histEnvelope(id, 1, 1000000, msgUserChunk("before"))})
	b := NewBridge(GrokConfig{Bin: os.Args[0], GrokHome: dir, LastSessionFile: filepath.Join(dir, "last.json"),
		SpawnEnv: []string{"CAPRI_IDLE_TEST_DIR=" + dir}, ResidentCap: -1, GrokProcessIdleTimeout: 15 * time.Minute})
	t.Cleanup(b.Shutdown)
	allowIdleExit(t, dir)
	ctx := t.Context()

	if res, err := b.ResumeSession(ctx, id, "/ws"); err != nil || res["deferred"] != true {
		t.Fatalf("cold replay failed: %v, %v", res, err)
	}
	events, unsub := b.Subscribe()
	defer unsub()
	if err := b.ensureResident(ctx, id); err != nil {
		t.Fatalf("ensureResident: %v", err)
	}
	deadline := time.After(200 * time.Millisecond)
	for {
		select {
		case ev := <-events:
			if ev[kType] == "session_load_started" || ev[kType] == "session_load_finished" {
				t.Fatalf("implicit ensureResident broadcast %v", ev)
			}
		case <-deadline:
			return
		}
	}
}

func TestEnsureBootedIgnoresCallerCancelForSharedBoot(t *testing.T) {
	childDir := t.TempDir()
	b := NewBridge(GrokConfig{Bin: os.Args[0], GrokHome: childDir, LastSessionFile: filepath.Join(childDir, "last.json"),
		SpawnEnv: []string{"CAPRI_IDLE_TEST_DIR=" + childDir}, ResidentCap: -1})
	t.Cleanup(b.Shutdown)
	allowIdleExit(t, childDir)
	events, unsub := b.Subscribe()
	defer unsub()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	err := b.ensureBooted(canceled)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ensureBooted(canceled) = %v, want context.Canceled", err)
	}
	b.mu.Lock()
	bootOK, bootErr := b.bootOK, b.bootError
	b.mu.Unlock()
	if !bootOK || bootErr != "" {
		t.Fatalf("caller cancel poisoned shared boot: bootOK=%v bootError=%q", bootOK, bootErr)
	}
	for {
		select {
		case ev := <-events:
			if ev[kType] == kError {
				t.Fatalf("caller cancel broadcast bogus error: %v", ev)
			}
		default:
			if err := b.ensureBooted(t.Context()); err != nil {
				t.Fatalf("follow-up ensureBooted failed: %v", err)
			}
			return
		}
	}
}
