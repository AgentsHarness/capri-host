package acp

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestEncodeCwdDirname(t *testing.T) {
	cases := map[string]string{
		"/Users/dev/ccwork":       "%2FUsers%2Fdev%2Fccwork",
		"/tmp":                    "%2Ftmp",
		"/Volumes/SD10/Learning":  "%2FVolumes%2FSD10%2FLearning",
		"/a b/c+d":                "%2Fa%20b%2Fc%2Bd",
		"/私有 目录":                  "%2F%E7%A7%81%E6%9C%89%20%E7%9B%AE%E5%BD%95",
		"/plain-dots_~tilde/name": "%2Fplain-dots_~tilde%2Fname",
	}
	for in, want := range cases {
		if got := EncodeCwdDirname(in); got != want {
			t.Errorf("EncodeCwdDirname(%q) = %q, want %q", in, got, want)
		}
	}
}

// writeSessionFile builds a fake grok home with one session's updates.
func writeSessionFile(t *testing.T, grokHome, cwd, sessionID string, lines []string) string {
	t.Helper()
	dir := filepath.Join(grokHome, "sessions", EncodeCwdDirname(cwd), sessionID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "updates.jsonl")
	var sb []byte
	for _, l := range lines {
		sb = append(sb, []byte(l)...)
		sb = append(sb, '\n')
	}
	if err := os.WriteFile(path, sb, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func envLine(ts int64, update any) string {
	raw, _ := json.Marshal(map[string]any{
		"timestamp": ts,
		"method":    "session/update",
		"params": map[string]any{
			"sessionId": "sess-1",
			"update":    update,
			"_meta":     map[string]any{"agentTimestampMs": ts},
		},
	})
	return string(raw)
}

func bgUpdate(taskID, command string) map[string]any {
	return bgUpdateWithLog(taskID, command, "/tmp/out.log")
}

func bgUpdateWithLog(taskID, command, outputFile string) map[string]any {
	return map[string]any{
		"sessionUpdate": "task_backgrounded",
		"task_id":       taskID,
		"command":       command,
		"description":   "desc " + taskID,
		"cwd":           "/tmp/ws",
		"output_file":   outputFile,
	}
}

func doneUpdate(taskID string, exit int) map[string]any {
	return map[string]any{
		"sessionUpdate": "task_completed",
		"task_snapshot": map[string]any{
			"task_id":   taskID,
			"exit_code": exit,
			"completed": true,
		},
	}
}

func doneUpdateWithOutput(taskID string, exit int, output string) map[string]any {
	return map[string]any{
		"sessionUpdate": "task_completed",
		"task_snapshot": map[string]any{
			"task_id":   taskID,
			"exit_code": exit,
			"completed": true,
			"output":    output,
		},
	}
}

func monitorUpdate(taskID, eventText string) map[string]any {
	return map[string]any{
		"sessionUpdate": "monitor_event",
		"task_id":       taskID,
		"event_text":    eventText,
	}
}

func schedUpdate(kind, taskID, prompt string) map[string]any {
	return map[string]any{
		"sessionUpdate":  kind,
		"task_id":        taskID,
		"prompt":         prompt,
		"human_schedule": "every 5m",
	}
}

func userChunk(ts int64, promptIdx int) string {
	raw, _ := json.Marshal(map[string]any{
		"timestamp": ts,
		"method":    "session/update",
		"params": map[string]any{
			"sessionId": "sess-1",
			"update": map[string]any{
				"sessionUpdate": "user_message_chunk",
				"content":       map[string]any{"type": "text", "text": "hi"},
				"_meta":         map[string]any{"promptIndex": promptIdx},
			},
			"_meta": map[string]any{"agentTimestampMs": ts},
		},
	})
	return string(raw)
}

func rewindMarkerLine(ts int64, target int) string {
	raw, _ := json.Marshal(map[string]any{
		"timestamp": ts,
		"method":    "session/update",
		"params": map[string]any{
			"sessionId": "sess-1",
			"update": map[string]any{
				"sessionUpdate":       "rewind_marker",
				"target_prompt_index": target,
			},
			"_meta": map[string]any{"agentTimestampMs": ts},
		},
	})
	return string(raw)
}

func TestParseTaskEventsOrderAndFields(t *testing.T) {
	home := t.TempDir()
	lines := []string{
		envLine(100, bgUpdate("t-1", "npm run dev")),
		envLine(101, userChunk(101, 0)),
		envLine(102, doneUpdate("t-1", 0)),
		envLine(103, schedUpdate("scheduled_task_created", "loop-1", "check status")),
		envLine(104, bgUpdate("t-2", "sleep 99")), // still running (orphan)
	}
	path := writeSessionFile(t, home, "/Users/dev/ccwork", "sess-1", lines)

	events, err := parseTaskEvents(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 4 {
		t.Fatalf("events = %d, want 4: %+v", len(events), events)
	}
	bg := events[0]
	if bg.Kind != "task_backgrounded" || bg.TaskID != "t-1" || bg.Command != "npm run dev" ||
		bg.Description != "desc t-1" || bg.Cwd != "/tmp/ws" || bg.OutputFile != "/tmp/out.log" ||
		bg.Timestamp != 100 {
		t.Errorf("bg event = %+v", bg)
	}
	if events[1].Kind != "task_completed" || events[1].TaskID != "t-1" ||
		events[1].ExitCode == nil || *events[1].ExitCode != 0 || !events[1].Completed {
		t.Errorf("done event = %+v", events[1])
	}
	if events[2].Kind != "scheduled_task_created" || events[2].TaskID != "loop-1" ||
		events[2].HumanSchedule != "every 5m" {
		t.Errorf("sched event = %+v", events[2])
	}
	if events[3].TaskID != "t-2" || events[3].Kind != "task_backgrounded" {
		t.Errorf("orphan event = %+v", events[3])
	}
}

func TestParseTaskEventsRewindDeadBranch(t *testing.T) {
	home := t.TempDir()
	// p1 → t-1 bg → p2 → t-2 bg → rewind to prompt 1 (keeps p1..t-1,
	// drops t-2) → p3 → t-3 bg. Surviving tasks: t-1, t-3 — mirrors the
	// agent's filter_rewind_lines (rewind target N truncates at prompt N's
	// start boundary).
	lines := []string{
		userChunk(1, 0),
		envLine(2, bgUpdate("t-1", "keep me")),
		userChunk(3, 1),
		envLine(4, bgUpdate("t-2", "dead branch")),
		rewindMarkerLine(5, 1),
		userChunk(6, 2),
		envLine(7, bgUpdate("t-3", "keep me too")),
	}
	path := writeSessionFile(t, home, "/tmp/ws", "sess-1", lines)
	events, err := parseTaskEvents(path)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, e := range events {
		ids = append(ids, e.TaskID)
	}
	want := []string{"t-1", "t-3"}
	if len(ids) != len(want) || ids[0] != want[0] || ids[1] != want[1] {
		t.Fatalf("ids = %v, want %v", ids, want)
	}
}

func TestRunningTasksLivenessProbe(t *testing.T) {
	home := t.TempDir()
	// The liveness signal is the open file handle, NOT log writes: the
	// held file was written ONCE (a silent task writes nothing more), the
	// closed file was written at the same time — only the held one counts.
	freshLog := filepath.Join(home, "held.log")
	held, err := os.OpenFile(freshLog, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	if _, err := held.WriteString("x"); err != nil {
		t.Fatal(err)
	}
	staleLog := filepath.Join(home, "closed.log")
	if err := os.WriteFile(staleLog, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	lines := []string{
		envLine(1, bgUpdateWithLog("t-alive", "npm run dev", freshLog)),
		envLine(2, bgUpdateWithLog("t-dead", "go run .", staleLog)),
		envLine(3, bgUpdateWithLog("t-done", "short task", freshLog)),
		envLine(4, doneUpdate("t-done", 0)),
	}
	path := writeSessionFile(t, home, "/Users/dev/ccwork", "sess-abc", lines)

	events, err := parseTaskEvents(path)
	if err != nil {
		t.Fatal(err)
	}
	running := runningTasks(events)
	if len(running) != 1 {
		t.Fatalf("running = %d, want 1: %+v", len(running), running)
	}
	if running[0].TaskID != "t-alive" || !running[0].Running {
		t.Errorf("running[0] = %+v, want t-alive with Running=true", running[0])
	}
	// The holder attribution: this test process is the one holding the fd.
	if running[0].PID != os.Getpid() {
		t.Errorf("running[0].PID = %d, want %d (the test process holds the log)",
			running[0].PID, os.Getpid())
	}
}

// TestDetachedRunningTasksWithoutActiveSession: ownership may only be
// judged against the agent's ACTIVE session (x.ai/task/list has no session
// override). With no session active, even a liveness-probed running task
// must NOT be reported as detached — the frontend would be told to distrust
// a task it actually owns.
func TestDetachedRunningTasksWithoutActiveSession(t *testing.T) {
	home := t.TempDir()
	heldLog := testActivityLog(t, home, "/Users/dev/ccwork", "sess-abc", "held.log")
	held, err := os.OpenFile(heldLog, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	writeSessionFile(t, home, "/Users/dev/ccwork", "sess-abc", []string{
		envLine(1, bgUpdateWithLog("t-alive", "npm run dev", heldLog)),
	})

	b := NewBridge(GrokConfig{Bin: "grok", HostID: "h", HostName: "host", GrokHome: home})
	running, err := b.SessionRunningTasks("sess-abc", "/Users/dev/ccwork")
	if err != nil || len(running) != 1 {
		t.Fatalf("probe should see the task running: %d %v", len(running), err)
	}
	if got := b.DetachedRunningTasks(context.Background(), "sess-abc", "/Users/dev/ccwork"); got != nil {
		t.Fatalf("detached = %+v, want nil without an active session", got)
	}
}

func TestLiveRegistryTaskIDs(t *testing.T) {
	// The three envelope shapes the bridge can hand back.
	cases := map[string]map[string]any{
		"nested ExtMethodResult": {"result": map[string]any{
			"result": map[string]any{"tasks": []any{
				map[string]any{"task_id": "t-1"},
			}},
		}},
		"flat result": {"result": map[string]any{
			"tasks": []any{map[string]any{"taskId": "t-2"}},
		}},
		"bare": {"tasks": []any{
			map[string]any{"task_id": "t-3"},
			"garbage",
			map[string]any{"command": "no id"},
		}},
	}
	for name, res := range cases {
		ids := liveRegistryTaskIDs(res)
		if len(ids) != 1 {
			t.Errorf("%s: ids = %v, want exactly one", name, ids)
		}
	}
	if ids := liveRegistryTaskIDs(nil); len(ids) != 0 {
		t.Errorf("nil reply: ids = %v, want empty", ids)
	}
}

func TestSessionsCwdDirHashFallback(t *testing.T) {
	home := t.TempDir()
	// Simulate a long-path slug-hash dir with a .cwd metadata file.
	hashDir := filepath.Join(home, "sessions", "myproject-abcdef0123456789")
	if err := os.MkdirAll(hashDir, 0o755); err != nil {
		t.Fatal(err)
	}
	longCwd := "/very/long/workspace/path/that/exceeds/the/url/encoded/dirname/limit/on/disc" +
		"/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" +
		"/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	if err := os.WriteFile(filepath.Join(hashDir, ".cwd"), []byte(longCwd), 0o600); err != nil {
		t.Fatal(err)
	}
	got := sessionsCwdDir(home, longCwd)
	if got != hashDir {
		t.Errorf("sessionsCwdDir = %q, want %q", got, hashDir)
	}
}

func TestBridgeSessionRunningTasks(t *testing.T) {
	home := t.TempDir()
	// t-alive: orphan whose log is HELD OPEN by this test process →
	// returned. t-done: completed → not returned.
	freshLog := testActivityLog(t, home, "/Users/dev/ccwork", "sess-abc", "held.log")
	held, err := os.OpenFile(freshLog, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	lines := []string{
		envLine(1, bgUpdateWithLog("t-alive", "npm run dev", freshLog)),
		envLine(2, bgUpdateWithLog("t-done", "short task", freshLog)),
		envLine(3, doneUpdate("t-done", 0)),
	}
	writeSessionFile(t, home, "/Users/dev/ccwork", "sess-abc", lines)

	b := NewBridge(GrokConfig{Bin: "grok", HostID: "h", HostName: "host", GrokHome: home})
	events, err := b.SessionRunningTasks("sess-abc", "/Users/dev/ccwork")
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].TaskID != "t-alive" || !events[0].Running {
		t.Fatalf("running events = %+v, want [t-alive Running]", events)
	}
	// Unknown session → empty list, no error.
	events, err = b.SessionRunningTasks("nope", "/Users/dev/ccwork")
	if err != nil {
		t.Fatalf("missing session should be empty, got error: %v", err)
	}
	if len(events) != 0 {
		t.Fatalf("missing session events = %d, want 0", len(events))
	}
}

func TestBridgeTaskLogFileAuthoritative(t *testing.T) {
	home := t.TempDir()
	// The on-disk log is the authoritative full stdout (TUI pager
	// writes it) — even when the snapshot carries a shorter output.
	logPath := testActivityLog(t, home, "/Users/dev/ccwork", "sess-abc", "task.log")
	if err := os.WriteFile(logPath, []byte("line1\nline2\nline3\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	lines := []string{
		envLine(1, bgUpdateWithLog("t-1", "npm run dev", logPath)),
		envLine(2, monitorUpdate("t-1", "line1\n")),
		envLine(3, monitorUpdate("t-1", "line2\n")),
		envLine(4, doneUpdateWithOutput("t-1", 0, "line1\nline2\n")),
	}
	writeSessionFile(t, home, "/Users/dev/ccwork", "sess-abc", lines)

	b := NewBridge(GrokConfig{Bin: "grok", HostID: "h", HostName: "host", GrokHome: home})
	tl, err := b.TaskLog("sess-abc", "/Users/dev/ccwork", "t-1")
	if err != nil {
		t.Fatal(err)
	}
	if tl.Command != "npm run dev" || tl.OutputFile != logPath {
		t.Errorf("TaskLog header = %+v", tl)
	}
	if tl.Output != "line1\nline2\nline3\n" {
		t.Errorf("Output = %q, want the on-disk log", tl.Output)
	}
	if !tl.Completed || tl.Failed || tl.Running || tl.Truncated {
		t.Errorf("flags = completed=%v failed=%v running=%v truncated=%v", tl.Completed, tl.Failed, tl.Running, tl.Truncated)
	}
}

func TestBridgeTaskLogTimelineFallback(t *testing.T) {
	home := t.TempDir()
	// No output file on disk (workspace cleaned / different host): the
	// log is reconstructed from monitor_event chunks + the completion
	// snapshot. Snapshot wins when longer (FE rule).
	lines := []string{
		envLine(1, bgUpdateWithLog("t-1", "serve", filepath.Join(home, "gone.log"))),
		envLine(2, monitorUpdate("t-1", "boot ok\n")),
		envLine(3, doneUpdateWithOutput("t-1", 1, "boot ok\nfatal: boom\n")),
	}
	writeSessionFile(t, home, "/tmp/ws", "sess-abc", lines)

	b := NewBridge(GrokConfig{Bin: "grok", HostID: "h", HostName: "host", GrokHome: home})
	tl, err := b.TaskLog("sess-abc", "/tmp/ws", "t-1")
	if err != nil {
		t.Fatal(err)
	}
	if tl.Output != "boot ok\nfatal: boom\n" {
		t.Errorf("Output = %q, want merged snapshot (longer)", tl.Output)
	}
	if !tl.Completed || !tl.Failed {
		t.Errorf("flags = completed=%v failed=%v, want true/true", tl.Completed, tl.Failed)
	}
	if tl.Running {
		t.Error("Running = true, want false (completed)")
	}
}

func TestBridgeTaskLogRunningAndNotFound(t *testing.T) {
	home := t.TempDir()
	// Still-running task: no completion in the timeline + log held open
	// by this test process → Running=true.
	heldLog := testActivityLog(t, home, "/tmp/ws", "sess-abc", "held.log")
	held, err := os.OpenFile(heldLog, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	if _, err := held.WriteString("streaming...\n"); err != nil {
		t.Fatal(err)
	}
	lines := []string{
		envLine(1, bgUpdateWithLog("t-run", "dev server", heldLog)),
		envLine(2, monitorUpdate("t-run", "streaming...\n")),
	}
	writeSessionFile(t, home, "/tmp/ws", "sess-abc", lines)

	b := NewBridge(GrokConfig{Bin: "grok", HostID: "h", HostName: "host", GrokHome: home})
	tl, err := b.TaskLog("sess-abc", "/tmp/ws", "t-run")
	if err != nil {
		t.Fatal(err)
	}
	if !tl.Running || tl.Completed {
		t.Errorf("flags = running=%v completed=%v, want running only", tl.Running, tl.Completed)
	}
	if tl.Output != "streaming...\n" {
		t.Errorf("Output = %q, want the held log content", tl.Output)
	}

	// Unknown task / unknown session → ErrTaskLogNotFound.
	if _, err := b.TaskLog("sess-abc", "/tmp/ws", "nope"); !errors.Is(err, ErrTaskLogNotFound) {
		t.Errorf("unknown task err = %v, want ErrTaskLogNotFound", err)
	}
	if _, err := b.TaskLog("nope", "/tmp/ws", "t-run"); !errors.Is(err, ErrTaskLogNotFound) {
		t.Errorf("unknown session err = %v, want ErrTaskLogNotFound", err)
	}
}

func TestSessionRunningTasksFromBackgroundTasksSnapshot(t *testing.T) {
	b := NewBridge(GrokConfig{Bin: "grok", HostID: "h", HostName: "host"})
	b.sessions["sess-snap"] = &SessionState{
		SessionID: "sess-snap",
		Cwd:       "/ws",
		backgroundTasks: taskProbeSnapshot([]any{
			map[string]any{
				"task_id":         "t-1",
				"command":         "npm run dev",
				"display_command": "dev server",
				"description":     "vite dev",
				"status":          "running",
				"output_file":     "/tmp/out.log",
				"cwd":             "/ws",
			},
			map[string]any{
				"task_id": "t-2",
				"command": "git pull",
				"status":  "completed",
				"cwd":     "/ws",
			},
		}),
	}

	events, err := b.SessionRunningTasks("sess-snap", "/ws")
	if err != nil {
		t.Fatalf("SessionRunningTasks error: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("events count = %d, want 1 running task: %v", len(events), events)
	}
	if events[0].TaskID != "t-1" || events[0].Command != "dev server" || !events[0].Running {
		t.Errorf("events[0] = %+v, want running t-1 dev server", events[0])
	}
}

// A cached entry whose file disappears is dropped on the next call and
// recomputed if the file reappears (both caches).
func TestTaskCachesDropMissingFile(t *testing.T) {
	home := t.TempDir()
	const sid = "sess-cache"
	path := writeSessionFile(t, home, "/ws", sid, []string{
		envLine(1, bgUpdate("t-1", "sleep 1")),
		histEnvelope(sid, 2, 30, msgUserChunk("hi")),
		histEnvelope(sid, 3, 40, msgAgentChunk("hello")),
	})
	b, _ := historyBridge(t, home)

	if sum, _ := b.sessionTaskCensusCached(home, "/ws", sid); sum.BgCount != 1 {
		t.Fatalf("initial census BgCount = %d, want 1", sum.BgCount)
	}
	if st, err := b.SessionStats(context.Background(), "/ws", sid); err != nil || st.Turns != 1 {
		t.Fatalf("initial stats = %+v, %v; want 1 turn", st, err)
	}

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if sum, _ := b.sessionTaskCensusCached(home, "/ws", sid); sum.BgCount != 0 {
		t.Errorf("census after removal = %+v, want zero", sum)
	}
	if st, err := b.SessionStats(context.Background(), "/ws", sid); err != nil || st.Turns != 0 {
		t.Errorf("stats after removal = %+v, %v; want zero", st, err)
	}
	if n := len(b.census.entries); n != 0 {
		t.Errorf("census cache kept %d entries after the file disappeared", n)
	}
	if n := len(b.stats.entries); n != 0 {
		t.Errorf("stats cache kept %d entries after the file disappeared", n)
	}

	// Reappearing file is recomputed rather than served from the old entry.
	writeSessionFile(t, home, "/ws", sid, []string{
		envLine(1, bgUpdate("t-1", "sleep 1")),
		envLine(2, bgUpdate("t-2", "sleep 2")),
		histEnvelope(sid, 3, 50, msgUserChunk("a")),
		histEnvelope(sid, 4, 60, msgAgentChunk("a1")),
		histEnvelope(sid, 5, 70, msgUserChunk("b")),
		histEnvelope(sid, 6, 80, msgAgentChunk("b1")),
	})
	if sum, _ := b.sessionTaskCensusCached(home, "/ws", sid); sum.BgCount != 2 {
		t.Errorf("census after reappearance BgCount = %d, want 2", sum.BgCount)
	}
	if st, err := b.SessionStats(context.Background(), "/ws", sid); err != nil || st.Turns != 2 {
		t.Errorf("stats after reappearance = %+v, %v; want 2 turns", st, err)
	}
}

func testActivityLog(t *testing.T, home, cwd, id, name string) string {
	t.Helper()
	path := filepath.Join(home, "sessions", EncodeCwdDirname(cwd), id, "terminal", name)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestCopiedTaskLogsStayInTheirSession(t *testing.T) {
	home := t.TempDir()
	b := NewBridge(GrokConfig{GrokHome: home})
	parent := testActivityLog(t, home, "/w", "parent", "term.log")
	held, err := os.Create(parent)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	if _, err := held.WriteString("parent secret"); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"parent", "symlink", "hardlink", "terminal-dir", "missing"} {
		t.Run(kind, func(t *testing.T) {
			child := "child-" + kind
			path := testActivityLog(t, home, "/w", child, "term.log")
			var err error
			switch kind {
			case "parent":
				path = parent
			case "symlink":
				err = os.Symlink(parent, path)
			case "hardlink":
				err = os.Link(parent, path)
			case "terminal-dir":
				if err = os.Remove(filepath.Dir(path)); err == nil {
					err = os.Symlink(filepath.Dir(parent), filepath.Dir(path))
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			writeSessionFile(t, home, "/w", child, []string{envLine(1, bgUpdateWithLog("same", "work", path)), envLine(2, monitorUpdate("same", "local timeline"))})
			log, err := b.TaskLog(child, "/w", "same")
			if err != nil || log.Output != "local timeline" || log.OutputFile != "" || log.Running || log.PID != 0 {
				t.Fatalf("%+v %v", log, err)
			}
			rows, err := b.SessionRunningTasks(child, "/w")
			if err != nil || len(rows) != 0 {
				t.Fatal(rows, err)
			}
		})
	}
	if b.HasStoredActivity("..", "/w") || b.HasStoredActivity("missing", "/w") {
		t.Fatal("invalid target accepted")
	}
	damaged := writeSessionFile(t, home, "/w", "bad", []string{envLine(1, bgUpdate("same", "work")), `{"params":`})
	if _, err := parseTaskEvents(damaged); err == nil {
		t.Fatal("incomplete record treated as complete")
	}
}

func TestActivityMixedTimestampsUseNativeRewindOrder(t *testing.T) {
	home := t.TempDir()
	b := NewBridge(GrokConfig{GrokHome: home})
	log := testActivityLog(t, home, "/w", "sess-1", "dead.log")
	held, err := os.Create(log)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	path := writeSessionFile(t, home, "/w", "sess-1", []string{
		userChunk(12, 0), envLine(20, bgUpdate("a", "keep")), userChunk(8, 1), envLine(9, bgUpdateWithLog("discarded", "dead", log)),
		`{"params":{"update":{"sessionUpdate":"rewind_marker","target_prompt_index":1}}}`,
		userChunk(17, 2), `{"params":{"update":{"sessionUpdate":"monitor_event","task_id":"a","event_text":"survived"}}}`,
	})
	if _, err := b.TaskLog("sess-1", "/w", "discarded"); !errors.Is(err, ErrTaskLogNotFound) {
		t.Fatal(err)
	}
	if got, err := b.TaskLog("sess-1", "/w", "a"); err != nil || got.Output != "survived" {
		t.Fatal(got, err)
	}
	if rows, err := b.SessionRunningTasks("sess-1", "/w"); err != nil || len(rows) != 0 {
		t.Fatal(rows, err)
	}
	if sum, _, err := scanTaskCensus(path); err != nil || sum.BgCount != 1 {
		t.Fatal(sum, err)
	}
}
