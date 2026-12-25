package timeline

import (
	"strings"
	"testing"
)

func TestSessionDiffAccumulatorFormats(t *testing.T) {
	acc := NewSessionDiffAccumulator("/repo")

	// 1. Multi-file unified patch (Codex/AGY patch.v1) with relative path normalization.
	acc.AddMultiFilePatch(`--- /dev/null
+++ b/src/new.go
@@ -0,0 +1,2 @@
+package main
+func hi() {}
--- a//repo/src/old.go
+++ b//repo/src/old.go
@@ -1,2 +1,2 @@
-old
+new
 keep
--- a/gone.txt
+++ /dev/null
@@ -1,1 +0,0 @@
-bye
`)

	// 2. Apply-patch format.
	acc.AddMultiFilePatch(`*** Begin Patch
*** Update File: src/app.ts
@@
-const x = 1
+const x = 2
*** End Patch`)

	// 3. Diff block (Pi write / DSH str_replace_editor).
	acc.AddDiffBlock("/repo/README.md", "hello\n", "hello\nworld\n")

	// 4. Pi numbered diff with hunk separator.
	acc.AddPiNumberedDiff("/repo/src/pi.ts", "  1 same\n- 2 a\n+ 2 A\n    ...\n-14 b\n+14 B\n+15 extra")

	files := acc.Files()
	byPath := make(map[string]SessionDiffFile, len(files))
	for _, f := range files {
		byPath[f.Path] = f
	}
	if f := byPath["src/new.go"]; f.Status != "added" || f.Additions != 2 || f.Deletions != 0 {
		t.Fatalf("unexpected src/new.go: %+v", f)
	}
	if f := byPath["src/old.go"]; f.Status != "modified" || f.Additions != 1 || f.Deletions != 1 {
		t.Fatalf("unexpected src/old.go: %+v", f)
	}
	if f := byPath["gone.txt"]; f.Status != "deleted" || f.Deletions != 1 {
		t.Fatalf("unexpected gone.txt: %+v", f)
	}
	if f := byPath["src/app.ts"]; f.Status != "modified" || f.Additions != 1 || f.Deletions != 1 {
		t.Fatalf("unexpected src/app.ts: %+v", f)
	}
	if f := byPath["README.md"]; f.Status != "modified" || f.Additions != 1 || f.Deletions != 0 {
		t.Fatalf("unexpected README.md: %+v", f)
	}
	if f := byPath["src/pi.ts"]; f.Status != "modified" || f.Additions != 3 || f.Deletions != 2 || !strings.Contains(f.Patch, "@@ -14,1 +14,2 @@") {
		t.Fatalf("unexpected src/pi.ts: %+v", f)
	}
}

func TestCollectFromReplaySkipsFailedAndMergesCompleted(t *testing.T) {
	rows := []map[string]any{
		// Codex patch.v1 completed
		{"params": map[string]any{"update": map[string]any{"sessionUpdate": "tool_call", "toolCallId": "c1", "title": "edit"}}},
		{"params": map[string]any{"update": map[string]any{
			"sessionUpdate": "tool_call_update", "toolCallId": "c1", "status": "completed", "toolFormat": "patch.v1",
			"content": []any{map[string]any{"type": "content", "content": map[string]any{"type": "text", "text": "--- a.go\n+++ a.go\n@@ -1 +1 @@\n-1\n+2\n"}}},
		}}},
		// Failed edit must be ignored
		{"params": map[string]any{"update": map[string]any{"sessionUpdate": "tool_call", "toolCallId": "c2", "title": "write", "rawInput": map[string]any{"path": "/repo/skip.go", "content": "bad"}}}},
		{"params": map[string]any{"update": map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": "c2", "status": "failed", "toolFormat": "dsh.file.v1"}}},
		// Pi structured diff completed
		{"params": map[string]any{"update": map[string]any{"sessionUpdate": "tool_call", "toolCallId": "c3", "title": "write"}}},
		{"params": map[string]any{"update": map[string]any{
			"sessionUpdate": "tool_call_update", "toolCallId": "c3", "status": "completed",
			"content": []any{map[string]any{"type": "diff", "path": "/repo/p.ts", "oldText": "", "newText": "export const a = 1\n"}},
		}}},
		// Pi numbered diff via rawOutput.details.diff
		{"params": map[string]any{"update": map[string]any{"sessionUpdate": "tool_call", "toolCallId": "c4", "title": "edit", "rawInput": map[string]any{"path": "/repo/n.ts"}}}},
		{"params": map[string]any{"update": map[string]any{
			"sessionUpdate": "tool_call_update", "toolCallId": "c4", "status": "completed",
			"rawOutput": map[string]any{"details": map[string]any{"diff": "  1 top\n- 2 old\n+ 2 new"}},
		}}},
		// DSH rawInput fallback
		{"params": map[string]any{"update": map[string]any{"sessionUpdate": "tool_call", "toolCallId": "c5", "title": "edit", "rawInput": map[string]any{"file_path": "/repo/d.js", "old_string": "foo", "new_string": "bar"}}}},
		{"params": map[string]any{"update": map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": "c5", "status": "completed", "toolFormat": "dsh.file.v1"}}},
	}

	acc := NewSessionDiffAccumulator("/repo")
	acc.CollectFromReplay(rows)
	files := acc.Files()
	if len(files) != 4 {
		t.Fatalf("expected 4 files (skip failed), got %+v", files)
	}
	want := []string{"a.go", "p.ts", "n.ts", "d.js"}
	for i, name := range want {
		if files[i].Path != name {
			t.Fatalf("file[%d] = %q, want %q", i, files[i].Path, name)
		}
	}
}
