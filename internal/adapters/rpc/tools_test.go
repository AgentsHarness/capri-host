package rpc

import (
	"reflect"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/timeline"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestToolDescriptionsLiveAndReplay(t *testing.T) {
	for _, tc := range []struct {
		name, runtime, title, kind, description string
		args                                    any
	}{
		{"bash", "dsh", "bash", "execute", "List files", `{"command":"ls","description":"List files"}`},
		{"run_code", "dsh", "run_code", "other", "Inspect data", `{"description":"Inspect data"}`},
		{"mcpToolCall", "codex", "lookup", "other", "Find references", object{"description": "Find references"}},
		{"dynamicToolCall", "codex", "lookup", "other", "Review files", `{"description":"Review files"}`},
		{"commandExecution", "codex", "ls", "execute", "", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var live []object
			p := peer{sink: protocol.Sink{Emit: func(e protocol.Event) {
				live = append(live, e.Tool.Update(e.Type))
			}}}
			var replay archiveReplay
			if tc.runtime == "dsh" {
				args := object{"description": tc.description}
				if tc.name == "bash" {
					args["command"] = "ls"
				}
				p.acpTool(object{"sessionUpdate": "tool_call", "toolCallId": "t", "title": tc.name, "kind": "other", "rawInput": args})
				p.acpTool(object{"sessionUpdate": "tool_call_update", "toolCallId": "t", "status": "completed"})
				replay.dshEvents([]any{object{"type": "tool/call", "id": "t", "name": tc.name, "args": tc.args}, object{"type": "tool/result", "id": "t"}})
			} else {
				item := object{"id": "t", "type": tc.name, "arguments": tc.args, "tool": tc.title, "status": "completed"}
				if tc.kind == "execute" {
					item["command"] = "ls"
					delete(item, "tool")
				}
				p.codexTool(item, false, "turn")
				p.codexTool(item, true, "turn")
				replay.codexTool(1, item)
			}
			var page capri.UpdatesPage
			for _, row := range replay.rows {
				page.Updates = append(page.Updates, row)
			}
			if len(live) != 2 || len(page.Updates) != 2 {
				t.Fatal(live, page.Updates)
			}
			check := func(phase string, call object) {
				t.Helper()
				input := stdio.Map(call["rawInput"])
				if call["kind"] != tc.kind || call["runtimeId"] != tc.runtime || call["title"] != tc.title || stdio.Text(input["description"]) != tc.description {
					t.Fatalf("%s: lost tool identity or description: %v", phase, call)
				}
				if tc.kind == "execute" && (input["command"] != "ls" || call["toolFormat"] != "command.v1") {
					t.Fatalf("%s: command fallback missing: %v", phase, call)
				}
			}
			check("live", live[0])
			call := stdio.Map(stdio.Map(replay.rows[0]["params"])["update"])
			check("replay", call)
			timeline.ApplyUpdatesDetail(&page, capri.SessionUpdatesOpts{Detail: capri.DetailLite})
			if len(page.Updates) != 1 || call["status"] != "completed" {
				t.Fatal(page.Updates)
			}
			check("lite", call)
		})
	}
}

func TestCodexNativeToolResults(t *testing.T) {
	for _, tc := range []struct {
		item   object
		status string
		output any
	}{
		{object{"type": "dynamicToolCall", "success": false, "contentItems": []any{"failure"}}, "failed", []any{"failure"}},
		{object{"type": "mcpToolCall", "result": object{"structuredContent": object{"count": 2}}}, "completed", object{"structuredContent": object{"count": 2}}},
		{object{"type": "imageGeneration", "result": "encoded-data", "savedPath": "picture.png"}, "completed", object{"savedPath": "picture.png"}},
		{object{"type": "imageGeneration", "failure": "invalid"}, "failed", object{"failure": "invalid"}},
		{object{"type": "webSearch", "query": "local", "results": []any{"local result"}}, "completed", []any{"local result"}},
	} {
		tc.item["id"] = "fixture"
		var live object
		p := peer{sink: protocol.Sink{Emit: func(e protocol.Event) { live = e.Tool.Update(e.Type) }}}
		p.codexTool(tc.item, false, "turn")
		p.codexTool(tc.item, true, "turn")
		var replay archiveReplay
		replay.codexTool(1, tc.item)
		last := stdio.Map(stdio.Map(replay.rows[1]["params"])["update"])
		for _, update := range []object{live, last} {
			if update["status"] != tc.status || !reflect.DeepEqual(update["rawOutput"], tc.output) {
				t.Fatalf("%v result: %v", tc.item["type"], update)
			}
		}
	}
}

func TestGeneratedImageLiveAndReplay(t *testing.T) {
	var live object
	p := peer{sink: protocol.Sink{Emit: func(e protocol.Event) { live = e.Tool.Update(e.Type) }}}
	p.codexEvent("item/completed", object{"turnId": "turn", "item": object{
		"id": "pic", "type": "imageGeneration", "status": "completed", "result": "large-payload",
	}}, nil)
	item := rolloutItem(object{"id": "pic", "type": "Extension", "kind": "image_gen.generation",
		"status": "completed", "result": "large-payload", "completedAtMs": float64(150)})
	var replay archiveReplay
	replay.codexEvents([]object{{"id": "turn", "items": []any{item}, "status": "completed"}}, 100)
	local := archiveReplay{prompt: "local"}
	local.content(100, "user_message_chunk", archiveText("draw"), "", false)
	local.content(200, "agent_message_chunk", archiveText("done"), "", false)
	rows := mergeGeneratedImages(local.rows, replay.rows)
	if len(rows) != 3 || len(mergeGeneratedImages(rows, replay.rows)) != 3 {
		t.Fatal("generated image missing or duplicated", rows)
	}
	params := stdio.Map(rows[1]["params"])
	if stdio.Map(params["_meta"])["promptId"] != "local" {
		t.Fatal("lost local prompt identity", params)
	}
	var page capri.UpdatesPage
	archive := archiveReplay{prompt: "turn"}
	archive.codexTool(100, item)
	for _, row := range archive.rows {
		page.Updates = append(page.Updates, row)
	}
	timeline.ApplyUpdatesDetail(&page, capri.SessionUpdatesOpts{Detail: capri.DetailLite})
	lite := stdio.Map(stdio.Map(archive.rows[0]["params"])["update"])
	for _, update := range []object{live, lite, stdio.Map(params["update"])} {
		ref := object{"turnId": "turn", "itemId": "pic", "index": 0}
		if !reflect.DeepEqual(update["generatedImage"], ref) || stdio.Map(update["rawOutput"])["result"] != nil {
			t.Fatalf("expected a reference without image data: %v", update)
		}
	}
	item["status"] = "failed"
	p.codexEvent("item/completed", object{"turnId": "turn", "item": item}, nil)
	if live["generatedImage"] != nil || live["status"] != "failed" {
		t.Fatal(live)
	}
}

func TestCodexLateToolDescription(t *testing.T) {
	var got protocol.Event
	p := peer{sink: protocol.Sink{Emit: func(e protocol.Event) { got = e }}}
	item := object{"type": "commandExecution", "id": "cmd", "command": "ls", "reason": "Approval needed"}
	p.codexTool(item, false, "turn")
	if _, ok := stdio.Map(got.Tool.RawInput)["description"]; ok {
		t.Fatal("approval prompt used for the command title")
	}
	item["arguments"] = object{"description": "List files"}
	p.codexTool(item, true, "turn")
	if stdio.Map(got.Tool.RawInput)["description"] != "List files" {
		t.Fatal("completion dropped the description")
	}
}

func TestDSHCommandResult(t *testing.T) {
	var got protocol.Event
	p := peer{sink: protocol.Sink{Emit: func(e protocol.Event) { got = e }}}
	for _, tc := range []struct {
		name, title, text, status string
		code, signal              any
	}{
		{"nonzero", "bash", "[stderr]\nerror\n[exit code: 7]", "failed", 7, nil},
		{"signal", "bash", "(no output)\n[killed by signal: SIGTERM]", "failed", nil, "SIGTERM"},
		{"literal", "bash", "[exit code: 7]", "completed", nil, nil},
		{"middle", "bash", "first\n[exit code: 7]\nnext", "completed", nil, nil},
		{"non-shell", "read", "document\n[exit code: 7]", "completed", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p.acpTool(object{"sessionUpdate": "tool_call", "toolCallId": "id", "kind": "other", "title": tc.title, "status": "in_progress"})
			p.acpTool(object{"sessionUpdate": "tool_call_update", "toolCallId": "id", "status": "completed", "content": toolText(tc.text)})
			wire := got.Tool.Update(got.Type)
			out := stdio.Map(wire["rawOutput"])
			if wire["status"] != tc.status || out["exitCode"] != tc.code || out["signal"] != tc.signal || wire["title"] != tc.title || len(p.tools) != 0 {
				t.Fatal(wire)
			}
		})
	}
}

func TestCodexMultiFileChangeAndCancelledApproval(t *testing.T) {
	var got protocol.Event
	var ask protocol.Interaction
	p := peer{sink: protocol.Sink{
		Emit: func(e protocol.Event) { got = e },
		Ask:  func(req protocol.Interaction, _ func(protocol.Answer) error) { ask = req },
	}}
	item := object{"type": "fileChange", "id": "file", "changes": []any{
		object{"path": "a b", "kind": object{"type": "add"}, "diff": "one\ntwo"},
		object{"path": "before", "kind": object{"type": "update", "move_path": "after"}, "diff": "@@ -1 +1 @@\n-old\n+new\n"},
		object{"path": "deleted", "kind": object{"type": "delete"}, "diff": "gone\n"},
	}}
	p.codexTool(item, false, "turn")
	if stdio.Map(got.Tool.RawOutput)["fileCount"] != 3 {
		t.Fatalf("initial multi-file edit: %+v", got.Tool)
	}
	p.codexEvent("item/fileChange/requestApproval", object{"itemId": "file", "reason": "Confirm"}, 1)
	for _, path := range []string{"3 个文件", "a b", "before → after", "deleted"} {
		if !strings.Contains(ask.Title, path) {
			t.Fatalf("missing path %q in %q", path, ask.Title)
		}
	}
	_, record := p.approval("file")
	record(true, true)
	item["status"] = "declined"
	p.codexTool(item, true, "turn")
	out := stdio.Map(got.Tool.RawOutput)
	if got.Tool.Status != "failed" || out["cancelled"] != true || out["declined"] != nil || out["fileCount"] != 3 || out["insertions"] != 3 || out["deletions"] != 2 {
		t.Fatal(out)
	}
	content := stdio.Map(stdio.List(got.Tool.Content)[0])["content"]
	want := "--- /dev/null\n+++ a b\n@@ -0,0 +1,2 @@\n+one\n+two\n--- before\n+++ after\n@@ -1 +1 @@\n-old\n+new\n--- deleted\n+++ /dev/null\n@@ -1,1 +0,0 @@\n-gone\n"
	if stdio.Map(content)["text"] != want {
		t.Fatal(content)
	}
}

func TestCodexRolloutFileChanges(t *testing.T) {
	item := rolloutItem(object{"type": "FileChange", "id": "edit", "status": "completed", "changes": object{
		"z":   object{"type": "delete", "content": "gone"},
		"a b": object{"type": "add", "content": "new\n"},
		"c":   object{"type": "update", "move_path": "d", "unified_diff": "@@ -3 +3 @@\n-old\n+replacement\n"},
	}})
	var replay archiveReplay
	replay.codexTool(1, item)
	if len(replay.rows) != 2 {
		t.Fatalf("single start and finish expected: %v", replay.rows)
	}
	update := stdio.Map(stdio.Map(replay.rows[1]["params"])["update"])
	out := stdio.Map(update["rawOutput"])
	if update["toolCallId"] != "edit" || out["fileCount"] != 3 || out["insertions"] != 2 || out["deletions"] != 2 || stdio.Map(update["rawInput"])["path"] != "a b" {
		t.Fatalf("unexpected replay: %v", update)
	}
	body := stdio.Text(stdio.Map(stdio.Map(stdio.List(update["content"])[0])["content"])["text"])
	if !strings.Contains(body, "+new\n--- c\n+++ d\n@@ -3 +3 @@\n-old\n+replacement\n--- z\n+++ /dev/null\n") || !strings.HasSuffix(body, "-gone\n") {
		t.Fatal(body)
	}
}

func TestNormalizedToolContracts(t *testing.T) {
	var got protocol.Event
	agyPeer := peer{driver: &Driver{Kind: "agy"}, sink: protocol.Sink{Emit: func(e protocol.Event) { got = e }}}

	// AGY update_steps -> toolFormat: plan.steps.v1
	agyPeer.acpTool(object{"sessionUpdate": "tool_call", "toolCallId": "s1", "name": "update_steps", "title": "Run update_steps", "status": "completed"})
	if got.Tool.Extra["toolFormat"] != "plan.steps.v1" {
		t.Fatalf("update_steps toolFormat = %v, want plan.steps.v1", got.Tool.Extra["toolFormat"])
	}

	// AGY read_file binary image notice -> mediaMime
	agyPeer.acpTool(object{
		"sessionUpdate": "tool_call", "toolCallId": "r1", "kind": "read", "name": "read_file", "status": "completed",
		"content": toolText("Showing binary file of type image/png (MediaResolution=high)"),
	})
	if got.Tool.Extra["mediaMime"] != "image/png" {
		t.Fatalf("read_file mediaMime = %v, want image/png", got.Tool.Extra["mediaMime"])
	}
	// Multi-line text must not produce mediaMime.
	agyPeer.acpTool(object{
		"sessionUpdate": "tool_call", "toolCallId": "r2", "kind": "read", "name": "read_file", "status": "completed",
		"content": toolText("Showing binary file of type image/png (MediaResolution=high)\nextra"),
	})
	if _, has := got.Tool.Extra["mediaMime"]; has {
		t.Fatalf("unexpected mediaMime on multi-line notice: %v", got.Tool.Extra["mediaMime"])
	}

	// DSH ask_user_question -> toolFormat: question.answers.v1
	dshPeer := peer{driver: &Driver{Kind: "dsh"}, sink: protocol.Sink{Emit: func(e protocol.Event) { got = e }}}
	dshPeer.acpTool(object{"sessionUpdate": "tool_call", "toolCallId": "q1", "kind": "other", "title": "ask_user_question", "status": "completed"})
	if got.Tool.Extra["toolFormat"] != "question.answers.v1" {
		t.Fatalf("ask_user_question toolFormat = %v, want question.answers.v1", got.Tool.Extra["toolFormat"])
	}

	// Codex commandExecution -> taskFold: true; empty fileChange -> toolFormat: patch.v1
	cmd := codexToolCall(object{"type": "commandExecution", "id": "c1", "command": "ls"})
	if cmd == nil || cmd.Extra["taskFold"] != true || cmd.Extra["toolFormat"] != "command.v1" {
		t.Fatalf("codex commandExecution extra = %+v", cmd)
	}
	edit := codexToolCall(object{"type": "fileChange", "id": "e1"})
	if edit == nil || edit.Extra["toolFormat"] != "patch.v1" {
		t.Fatalf("codex fileChange extra = %+v", edit)
	}
}
