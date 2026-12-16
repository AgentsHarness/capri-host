package rpc

import (
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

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
			p.dshTool(object{"sessionUpdate": "tool_call", "toolCallId": "id", "kind": "other", "title": tc.title, "status": "in_progress"})
			p.dshTool(object{"sessionUpdate": "tool_call_update", "toolCallId": "id", "status": "completed", "content": toolText(tc.text)})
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
	p.codexTool(item, false)
	p.codexEvent("item/fileChange/requestApproval", object{"itemId": "file", "reason": "Confirm"}, 1)
	for _, path := range []string{"a b", "before", "after", "deleted"} {
		if !strings.Contains(ask.Title, path) {
			t.Fatalf("missing path %q in %q", path, ask.Title)
		}
	}
	_, record := p.approval("file")
	record(true, true)
	item["status"] = "declined"
	p.codexTool(item, true)
	out := stdio.Map(got.Tool.RawOutput)
	if got.Tool.Status != "failed" || out["cancelled"] != true || out["declined"] != nil || out["insertions"] != 3 || out["deletions"] != 2 {
		t.Fatal(out)
	}
	content := stdio.Map(stdio.List(got.Tool.Content)[0])["content"]
	want := "--- /dev/null\n+++ a b\n@@ -0,0 +1,2 @@\n+one\n+two\n--- before\n+++ after\n@@ -1 +1 @@\n-old\n+new\n--- deleted\n+++ /dev/null\n@@ -1,1 +0,0 @@\n-gone\n"
	if stdio.Map(content)["text"] != want {
		t.Fatal(content)
	}
}
