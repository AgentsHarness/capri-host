package pi

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func toolText(s string) []any {
	return []any{object{"type": "text", "text": s}}
}

func firstToolText(tool *protocol.Tool) string {
	block := stdio.Map(stdio.List(tool.Content)[0])
	return stdio.Text(stdio.Map(block["content"])["text"])
}

func TestPiToolSnapshots(t *testing.T) {
	var calls toolCalls
	now := time.Unix(100, 0)
	for _, id := range []string{"a", "b"} {
		e := calls.event(object{"type": "tool_execution_start", "toolCallId": id, "toolName": "bash", "args": object{"command": "echo " + id}}, now)
		if e.Type != protocol.ToolCall || e.Tool.Kind != "execute" || stdio.Map(e.Tool.RawInput)["command"] != "echo "+id {
			t.Fatal(e)
		}
	}
	preview := func(id string, offset time.Duration, s string) *protocol.Tool {
		e := calls.event(object{"type": "tool_execution_update", "toolCallId": id, "partialResult": object{"content": toolText(s)}}, now.Add(offset))
		return e.Tool
	}
	if preview("a", 0, "") != nil {
		t.Fatal("empty snapshot consumed the first update")
	}
	first := preview("a", 0, "first")
	if first == nil || first.Status != "in_progress" || first.Extra["transient"] != true || firstToolText(first) != "first" || first.RawInput != nil {
		t.Fatal(first)
	}
	if preview("a", time.Millisecond, "first\nsecond") != nil || firstToolText(preview("b", time.Millisecond, "parallel")) != "parallel" {
		t.Fatal("throttle must be per id")
	}
	large := strings.Repeat("界", 10000) + "tail"
	next := preview("a", time.Second, large)
	got := firstToolText(next)
	if len(got) > toolPreviewBytes || !utf8.ValidString(got) || !strings.HasSuffix(got, "tail") || stdio.Map(next.RawOutput)["truncated"] != true {
		t.Fatal("bad tail snapshot")
	}
	last := calls.event(object{"type": "tool_execution_end", "toolCallId": "a", "durationMs": 707.0, "isError": true,
		"result": object{"content": toolText("failure\n\nCommand exited with code 7"), "structuredContent": object{"output": large, "exit_code": 7.0}}}, now.Add(time.Second))
	if last.Type != protocol.ToolUpdate || last.Tool.Status != "failed" || stdio.Map(last.Tool.RawOutput)["durationMs"] != 707.0 || last.Tool.Extra["transient"] != nil || stdio.Map(last.Tool.RawOutput)["exitCode"] != 7.0 {
		t.Fatal(last)
	}
	if !fitsToolBudget(last.Tool.Update(last.Type), 1024) || preview("a", time.Minute, "late") != nil || len(calls.active) != 1 {
		t.Fatal("retained structuredContent or reopened a finished call")
	}
}

func TestPiToolEditFallbackAndWrite(t *testing.T) {
	calls := toolCalls{cwd: t.TempDir()}
	finish := func(name string, args, details object, failed bool) *protocol.Tool {
		calls.event(object{"type": "tool_execution_start", "toolName": name, "toolCallId": "t", "args": args}, time.Time{})
		return calls.event(object{"type": "tool_execution_end", "toolCallId": "t", "result": object{"content": toolText("result"), "details": details}, "isError": failed}, time.Time{}).Tool
	}
	args := object{"path": "a.txt", "edits": []any{object{"oldText": "before", "newText": "after"}, object{"oldText": "remove", "newText": ""}}}
	fallback := finish("edit", args, object{"firstChangedLine": 12.0}, false)
	blocks := stdio.List(fallback.Content)
	if len(blocks) != 3 || stdio.Map(blocks[1])["newLine"] != 12.0 || stdio.Map(blocks[2])["oldText"] != "remove" || stdio.Map(blocks[2])["newText"] != "" {
		t.Fatal(fallback.Content)
	}
	if bad := finish("edit", args, nil, true); bad.Status != "failed" || len(stdio.List(bad.Content)) != 1 {
		t.Fatal("displayed rejected edits", bad)
	}
	write := finish("write", object{"path": "a.txt", "content": "one\ntwo\n"}, nil, false)
	if write.Kind != "write" || stdio.Map(write.RawOutput)["insertions"] != 2 || stdio.Map(stdio.List(write.Content)[1])["newText"] != "one\ntwo\n" {
		t.Fatal(write)
	}
	large := finish("edit", args, object{"diff": strings.Repeat("+1 hello\n", 25000), "patch": strings.Repeat("x", 200000)}, false)
	if !fitsToolBudget(large.Update(protocol.ToolUpdate), toolTextBytes) || stdio.Map(large.RawOutput)["insertions"] != 25000 || stdio.Map(large.RawOutput)["truncated"] != true {
		t.Fatal("large diff lost totals or exceeded its preview budget")
	}
}

func TestPiToolMediaAndBudgets(t *testing.T) {
	var calls toolCalls
	data := "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="
	big := strings.Repeat("A", toolImageBytes+4)
	result := object{"content": []any{object{"type": "text", "text": "caption"}, object{"type": "image", "mimeType": "image/png", "data": data}, object{"type": "image", "mimeType": "image/jpeg", "data": big}},
		"details": object{"truncation": object{"content": big, "totalBytes": 999.0}, "imageUnsupportedByModel": "text-only"}, "structuredContent": object{"data": data}}
	update := calls.event(object{"type": "tool_execution_end", "toolName": "read", "toolCallId": "image", "result": result}, time.Time{}).Tool
	raw := stdio.Map(update.RawOutput)
	encoded, err := json.Marshal(update.Update(protocol.ToolUpdate))
	if err != nil || len(encoded) > 2048 || strings.Count(string(encoded), data) != 1 || len(stdio.List(update.Content)) != 2 || raw["imageMime"] != "image/png" || raw["truncated"] != true {
		t.Fatal("invalid mixed result", len(encoded), err)
	}
	trunc := stdio.Map(stdio.Map(raw["details"])["truncation"])
	if trunc["content"] != nil || trunc["totalBytes"] != 999.0 || stdio.Map(stdio.Map(result["details"])["truncation"])["content"] != big {
		t.Fatal("truncation details were duplicated or source was mutated")
	}
}

func TestPiToolSearchSummaries(t *testing.T) {
	for _, tc := range []struct {
		name, text, key string
		n               int
	}{
		{"grep", "a.ts-1- see b.ts:3: reference\na.ts:2: found\nb.ts:5: found\n\n[2 matches limit reached]", "matchCount", 2},
		{"find", "a.ts\nb.ts\n\n[2 results limit reached]", "fileCount", 2},
		{"find", "No files found matching pattern", "fileCount", 0},
		{"ls", "dir/\nfile", "entryCount", 2},
		{"ls", "(empty directory)", "entryCount", 0},
	} {
		var calls toolCalls
		result := object{"content": toolText(tc.text), "details": object{"matchLimitReached": 2.0}}
		e := calls.event(object{"type": "tool_execution_end", "toolCallId": "x", "toolName": tc.name, "result": result}, time.Time{})
		if stdio.Map(e.Tool.RawOutput)[tc.key] != tc.n || firstToolText(e.Tool) != tc.text {
			t.Errorf("%s: %v", tc.name, e.Tool)
		}
	}
}

func TestPiToolRPCMatchesNativeHistory(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "native.jsonl")
	var updates []object
	p := peer{tools: toolCalls{cwd: dir}, sink: protocol.Sink{Emit: func(e protocol.Event) { updates = append(updates, e.Tool.Update(e.Type)) }}}
	frames := []string{
		`{"type":"tool_execution_start","toolCallId":"ed","toolName":"edit","args":{"path":"src/a.ts","edits":[{"oldText":"a","newText":"A"},{"oldText":"b","newText":"B"}]}}`,
		`{"type":"tool_execution_end","toolCallId":"ed","toolName":"edit","durationMs":31,"isError":false,"result":{"content":[{"type":"text","text":"Successfully replaced 2 blocks"}],"details":{"firstChangedLine":2,"diff":"  1 same\n- 2 a\n+ 2 A\n    ...\n-14 b\n+14 B\n+15 extra"}}}`,
	}
	for _, line := range frames {
		var frame object
		if err := json.Unmarshal([]byte(line), &frame); err != nil {
			t.Fatal(err)
		}
		p.receive(nil, frame)
	}
	if len(updates) != 2 {
		t.Fatal(updates)
	}
	loc := stdio.Map(stdio.List(updates[1]["locations"])[0])
	out := stdio.Map(updates[1]["rawOutput"])
	if loc["path"] != filepath.Join(dir, "src/a.ts") || loc["line"] != int64(2) || out["insertions"] != 3 || out["deletions"] != 2 || out["durationMs"] != 31.0 {
		t.Fatal(updates)
	}
	header, _ := json.Marshal(object{"type": "session", "id": "pi-test", "cwd": dir})
	native := string(header) + `
{"id":"a","type":"message","message":{"role":"assistant","stopReason":"toolUse","content":[{"type":"toolCall","id":"ed","name":"edit","arguments":{"path":"src/a.ts","edits":[{"oldText":"a","newText":"A"},{"oldText":"b","newText":"B"}]}}]}}
{"id":"r","parentId":"a","type":"message","message":{"role":"toolResult","toolCallId":"ed","toolName":"edit","durationMs":31,"isError":false,"content":[{"type":"text","text":"Successfully replaced 2 blocks"}],"details":{"firstChangedLine":2,"diff":"  1 same\n- 2 a\n+ 2 A\n    ...\n-14 b\n+14 B\n+15 extra"}}}
`
	if err := os.WriteFile(path, []byte(native), 0600); err != nil {
		t.Fatal(err)
	}
	rows, err := (Driver{}).History(t.Context(), protocol.HistorySource{File: path, Cwd: dir, NativeID: "pi-test"})
	if err != nil || len(rows) != len(updates) {
		t.Fatal(err, rows)
	}
	for i, row := range rows {
		got, _ := json.Marshal(stdio.Map(row["params"])["update"])
		want, _ := json.Marshal(updates[i])
		if string(got) != string(want) {
			t.Fatalf("replayed: %s, live: %s", got, want)
		}
	}
}

func TestPiToolBashRPC(t *testing.T) {
	frames := []string{
		`{"type":"tool_execution_start","toolCallId":"cmd","toolName":"bash","args":{"command":"printf 'one\\ntwo\\n'"}}`,
		`{"type":"tool_execution_update","toolCallId":"cmd","toolName":"bash","partialResult":{"content":[{"type":"text","text":"one\n"}]}}`,
		`{"type":"tool_execution_end","toolCallId":"cmd","toolName":"bash","durationMs":365,"isError":false,"result":{"content":[{"type":"text","text":"one\ntwo\n"}],"structuredContent":{"exit_code":0,"output":"one\ntwo\n","wall_time_seconds":0.4,"truncated":false}}}`,
	}
	var events []protocol.Event
	p := peer{sink: protocol.Sink{Emit: func(e protocol.Event) { events = append(events, e) }}}
	for _, line := range frames {
		var frame object
		if err := json.Unmarshal([]byte(line), &frame); err != nil {
			t.Fatal(err)
		}
		p.receive(nil, frame)
	}
	if len(events) != 3 || events[1].Type != protocol.ToolUpdate || firstToolText(events[1].Tool) != "one\n" || firstToolText(events[2].Tool) != "one\ntwo\n" {
		t.Fatal(events)
	}
	if raw := stdio.Map(events[2].Tool.RawOutput); raw["durationMs"] != 365.0 || raw["exitCode"] != 0.0 || raw["output"] != nil {
		t.Fatal(raw)
	}
}
