package rpc

import (
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestAGYActivity(t *testing.T) {
	const parent = "7507885a-a365-49af-a57e-452480fd35be"
	const agent = "fb36353b-163b-4bce-a557-ba1278dca302"
	const other = "93166737-dda4-4f49-aa79-1228d38b485e"
	const task = parent + "/task-3"
	ctx := t.Context()
	home, cwd := t.TempDir(), t.TempDir()
	t.Setenv("USERPROFILE", home)
	base := filepath.Join(home, ".gemini", "antigravity-cli")
	driver := &Driver{Kind: "agy", Bin: "never-launch", Env: []string{"HOME=" + home}}
	src := protocol.HistorySource{ID: driver.ArchiveID(parent), NativeID: parent, Cwd: cwd}
	uri := url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(cwd), "/")}
	uris, _ := json.Marshal([]string{uri.String()})
	run := fixtureDB(t, filepath.Join(base, "conversation_summaries.db"))
	run(`CREATE TABLE conversation_summaries(conversation_id,workspace_uris,title,preview,last_modified_time,step_count,parent_conversation_id,nesting_depth,app_data_dir,status,not_fully_idle,killed,agent_name)`)
	for id, owner := range map[string]string{parent: "", agent: parent, other: agent} {
		depth := 0
		if owner != "" {
			depth = 1
		}
		run(`INSERT INTO conversation_summaries VALUES(?,?,'title','example',datetime('now'),2,?,?,'antigravity-cli','CASCADE_RUN_STATUS_RUNNING',1,0,'self')`, id, string(uris), owner, depth)
	}
	write := func(owner, name, content string) {
		t.Helper()
		path := filepath.Join(base, "brain", owner, ".system_generated", name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(parent, "tasks/task-3.log", "first line")
	write(parent, "steps/4/output.txt", "Command exited with code 0.") // foreground
	write(parent, "logs/transcript.jsonl", `{"step_index":3,"type":"GENERIC","content":"Tool is running as a background task with task id: `+task+`\nTask Description: build\nTask logs are available at: ignored"}`)
	write(parent, "subagents/"+agent+".json", `{"conversationId":"`+agent+`","subagentDescriptor":{"role":"Reviewer"}}`)
	write(agent, "messages/"+parent+".json", `{"sender":"`+parent+`","recipient":"`+agent+`","content":"check release","sourceMetadata":{"tool":{"conversationId":"`+parent+`","toolCall":{"name":"invoke_subagent","id":"spawn"}}}}`)
	write(agent, "logs/transcript.jsonl", `{"type":"PLANNER_RESPONSE","tool_calls":[{"name":"read"}]}`)
	host := runtime.New(runtime.Config{Dir: t.TempDir()}, driver)
	defer host.Shutdown()
	if _, _, _, err := host.ListSessions(ctx); err != nil {
		t.Fatal(err)
	}
	req := capri.ActivityRequest{Target: capri.Target{SessionID: src.ID, Cwd: cwd}, TaskID: task}
	snap, err := host.SessionActivity(ctx, req)
	if err != nil || !snap.Tasks.Complete || !snap.Subagents.Complete || len(snap.Tasks.Items) != 1 || len(snap.Subagents.Items) != 1 {
		t.Fatal(snap, err)
	}
	cmd, child := snap.Tasks.Items[0], snap.Subagents.Items[0]
	if cmd.SessionID != src.ID || cmd.TaskID != task || cmd.Command != "build" || !cmd.Running || child.ParentSessionID != src.ID || child.SubagentID != agent || child.Description != "Reviewer" || child.TaskPreview != "check release" || child.ToolCallCount == nil || *child.ToolCallCount != 1 {
		t.Fatal(cmd, child)
	}
	if log, err := host.ActivityAction(ctx, req, capri.TaskOutput); err != nil || log.(*capri.TaskLog).Output != "first line" {
		t.Fatal(log, err)
	}
	for _, bad := range []string{other + "/task-3", parent + "/../task-3", parent + "/task-4"} {
		if _, err := driver.ActivityLog(ctx, src, bad); err == nil {
			t.Fatal(bad)
		}
	}
	foreign := src
	foreign.Cwd = t.TempDir()
	if _, err := driver.ActivityLog(ctx, foreign, task); !errors.Is(err, protocol.ErrConflict) {
		t.Fatal(err)
	}
	seen := agyRuns{}
	check := func(kinds ...protocol.Kind) []protocol.Event {
		t.Helper()
		events, _ := driver.agyChanges(ctx, src, seen, false)
		if len(events) != len(kinds) {
			t.Fatalf("got %v, want %v", events, kinds)
		}
		for i, k := range kinds {
			if events[i].Type != k {
				t.Fatal(events[i].Type, k)
			}
		}
		return events
	}
	check(protocol.TaskBackgrounded, protocol.SubagentSpawned)
	check()
	run(`UPDATE conversation_summaries SET step_count=3 WHERE conversation_id=?`, agent)
	check(protocol.SubagentProgress)
	write(parent, "tasks/task-3.log", strings.Repeat("x", 300000)+"last line")
	write(parent, "steps/3/output.txt", "Duration: 3s\nCommand exited with code 2.\n")
	write(parent, "messages/"+other+".json", `{"sender":"`+task+`","recipient":"`+parent+`","sourceMetadata":{"tool":{"conversationId":"`+parent+`","toolCall":{"name":"run_command","id":"build"}}}}`)
	write(parent, "messages/"+agent+".json", `{"sender":"`+agent+`","recipient":"`+parent+`","timestamp":"2026-12-24T14:05:08Z","content":"reviewed"}`)
	write(parent, "messages/"+parent+".json", `{"sender":"`+agent+`","recipient":"`+other+`","timestamp":"2026-12-24T14:05:10Z","content":"unrelated"}`)
	run(`UPDATE conversation_summaries SET status='CASCADE_RUN_STATUS_IDLE',not_fully_idle=0`)
	finished := check(protocol.TaskCompleted, protocol.SubagentFinished)
	if !finished[0].Task.Failed || finished[1].Text != "reviewed" || finished[1].SubagentStatus != "completed" {
		t.Fatal(finished)
	}
	check()
	log, err := driver.ActivityLog(ctx, src, task)
	if err != nil || !log.Truncated || !log.Completed || !log.Failed || log.Running || !strings.HasSuffix(log.Output, "last line") {
		t.Fatal("failed task tail", err)
	}
	if agents, err := driver.ActivitySubagents(ctx, src); err != nil || len(agents.Items) != 0 {
		t.Fatal(agents, err)
	}
	var rows []object
	for _, id := range []string{"spawn", "foreground", "build"} {
		rows = append(rows, object{"params": object{"update": object{"sessionUpdate": "tool_call", "toolCallId": id}}})
	}
	replay := driver.replayAGYActivity(ctx, src, rows)
	if len(replay) != 7 {
		t.Fatal(len(replay))
	}
	for index, kind := range map[int]string{1: "subagent_spawned", 2: "subagent_finished", 5: "task_backgrounded", 6: "task_completed"} {
		update := stdio.Map(stdio.Map(replay[index]["params"])["update"])
		if update["sessionUpdate"] != kind {
			t.Fatal(index, update["sessionUpdate"])
		}
	}
	run(`UPDATE conversation_summaries SET killed=1 WHERE conversation_id=?`, agent)
	seen = agyRuns{}
	events := check(protocol.TaskBackgrounded, protocol.TaskCompleted, protocol.SubagentSpawned, protocol.SubagentFinished)
	if events[3].SubagentStatus != "cancelled" {
		t.Fatal(events[3])
	}
}
