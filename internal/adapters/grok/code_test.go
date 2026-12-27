package grok

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/acp"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func cliInput(cwd, body string) protocol.ExtensionRequest {
	return protocol.ExtensionRequest{SessionCwd: cwd, Body: json.RawMessage(body)}
}

func writeNativeFixture(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestGrokTerminalAdmission(t *testing.T) {
	d := &Driver{}
	for _, body := range []string{
		`{"action":"open","rows":1,"cols":2}`,
		`{"action":"stop","streamId":"1"}`,
	} {
		if _, err := d.terminal(false)(t.Context(), cliInput(t.TempDir(), body)); !errors.Is(err, protocol.ErrInvalid) {
			t.Fatalf("%s: %v", body, err)
		}
	}
}

func TestUnloadedTerminalListAndCatalogChangesDoNotSpawnGrok(t *testing.T) {
	dir := t.TempDir()
	cwd := "/ws"
	const id = "sess-unloaded"
	encodedCwd := strings.ReplaceAll(cwd, "/", "%2F")
	sessDir := filepath.Join(dir, "sessions", encodedCwd, id)
	writeNativeFixture(t, filepath.Join(sessDir, "updates.jsonl"), `{"timestamp":1000,"method":"session/update","params":{"sessionId":"sess-unloaded","_meta":{"agentTimestampMs":1000},"update":{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"hi"}}}}`+"\n")
	d := &Driver{Bridge: acp.NewBridge(acp.GrokConfig{
		Bin:             "/nonexistent/grok",
		GrokHome:        dir,
		LastSessionFile: filepath.Join(dir, "last.json"),
		ResidentCap:     -1,
	})}
	t.Cleanup(d.Shutdown)
	res, err := d.ResumeSession(t.Context(), id, cwd)
	if err != nil || res["deferred"] != true {
		t.Fatalf("ResumeSession = %v, %v", res, err)
	}
	actions := map[string]protocol.ProviderHandler{}
	for _, op := range d.ProviderExtensions() {
		actions[op.Path] = op.Run
	}
	call := func(path, body string) (map[string]any, error) {
		req := cliInput(cwd, body)
		req.SessionID = id
		return actions[path](t.Context(), req)
	}
	terms, err := call(capri.GrokTerminalPath, `{"action":"list"}`)
	if err != nil || len(terms["result"].([]map[string]any)) != 0 {
		t.Fatalf("terminal list = %#v, %v", terms, err)
	}
	if _, err := call(capri.GrokTerminalPath, `{"action":"list","streamId":"t1"}`); !errors.Is(err, protocol.ErrNotFound) {
		t.Fatalf("terminal list with streamId err = %v, want ErrNotFound", err)
	}
	var changesExt protocol.Extension
	for _, ext := range d.SessionExtensions() {
		if ext.Name == "changes" && ext.Capability == capri.CatalogChanges {
			changesExt = ext
			break
		}
	}
	if changesExt.Run == nil {
		t.Fatal("missing Grok catalog.changes extension")
	}
	changes, err := changesExt.Run(t.Context(), protocol.HistorySource{ID: id, NativeID: id, Cwd: cwd}, nil)
	if err != nil {
		t.Fatalf("catalog changes err = %v", err)
	}
	payload, ok := changes.(capri.CatalogChangesPayload)
	if !ok || len(payload.Files) != 0 {
		t.Fatalf("catalog changes = %#v", changes)
	}
	if len(d.AgentProcesses()) != 0 {
		t.Fatalf("read-only unloaded queries spawned Grok: %v", d.AgentProcesses())
	}
}

func TestGrokCatalogChangesUnloadedLocalReplay(t *testing.T) {
	dir := t.TempDir()
	realDir := t.TempDir()
	linkParent := t.TempDir()
	cwd := filepath.Join(linkParent, "repo")
	if err := os.Symlink(realDir, cwd); err != nil {
		cwd = realDir
	}
	const id = "sess-unloaded-edits"
	encodedCwd := strings.ReplaceAll(cwd, "/", "%2F")
	sessDir := filepath.Join(dir, "sessions", encodedCwd, id)
	mathPath := filepath.Join(realDir, "src", "math.ts")
	lines := strings.Join([]string{
		`{"timestamp":1000,"method":"session/update","params":{"sessionId":"` + id + `","_meta":{"agentTimestampMs":1000},"update":{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"edit math"}}}}`,
		// Pre-approval diff update (no status="completed") must not be double-counted.
		`{"timestamp":1001,"method":"session/update","params":{"sessionId":"` + id + `","_meta":{"agentTimestampMs":1001},"update":{"sessionUpdate":"tool_call_update","toolCallId":"call_1","kind":"edit","content":[{"type":"diff","path":` + mustJSON(mathPath) + `,"oldText":"a","newText":"a\nb"}]}}}`,
		// Completed edit update.
		`{"timestamp":1002,"method":"session/update","params":{"sessionId":"` + id + `","_meta":{"agentTimestampMs":1002},"update":{"sessionUpdate":"tool_call_update","toolCallId":"call_1","status":"completed","content":[{"type":"diff","path":` + mustJSON(mathPath) + `,"oldText":"export const a = 1;","newText":"export const a = 1;\nexport const b = 2;\nexport const c = 3;"}]}}}`,
	}, "\n") + "\n"
	writeNativeFixture(t, filepath.Join(sessDir, "updates.jsonl"), lines)

	d := &Driver{Bridge: acp.NewBridge(acp.GrokConfig{
		Bin:             "/nonexistent/grok",
		GrokHome:        dir,
		LastSessionFile: filepath.Join(dir, "last.json"),
		ResidentCap:     -1,
	})}
	t.Cleanup(d.Shutdown)
	if res, err := d.ResumeSession(t.Context(), id, cwd); err != nil || res["deferred"] != true {
		t.Fatalf("ResumeSession = %v, %v", res, err)
	}
	res, err := d.catalogChanges(t.Context(), protocol.HistorySource{ID: id, NativeID: id, Cwd: cwd}, nil)
	if err != nil {
		t.Fatalf("catalogChanges err = %v", err)
	}
	payload := res.(capri.CatalogChangesPayload)
	if len(payload.Files) != 1 {
		t.Fatalf("expected 1 file from local replay, got %+v", payload.Files)
	}
	f := payload.Files[0]
	if f.Path != "src/math.ts" || f.Additions != 2 || f.Deletions != 0 || !strings.Contains(f.Patch, "+export const b = 2;") {
		t.Fatalf("unexpected local diff file: %+v", f)
	}
	if len(d.AgentProcesses()) != 0 {
		t.Fatalf("unloaded local diff query spawned Grok: %v", d.AgentProcesses())
	}
}

func TestGrokHunksToCatalogDiffs(t *testing.T) {
	realDir := t.TempDir()
	linkParent := t.TempDir()
	cwd := filepath.Join(linkParent, "repo")
	if err := os.Symlink(realDir, cwd); err != nil {
		cwd = realDir
	}
	rawHunks := []any{
		// Real Grok 1.0.116 hunk shape: source.type="agentEdit", patch=null, lineInfo + newText.
		map[string]any{
			"id":       "h1",
			"path":     filepath.Join(realDir, "src", "math.ts"),
			"lineInfo": map[string]any{"oldStart": float64(2), "oldCount": float64(0), "newStart": float64(2), "newCount": float64(2)},
			"source":   map[string]any{"type": "agentEdit", "prompt_index": float64(0)},
			"oldText":  nil,
			"newText":  "export function mul(a: number, b: number) { return a * b; }\nexport function div(a: number, b: number) { return a / b; }\n",
			"patch":    nil,
		},
		// Second hunk on the same file (replacement).
		map[string]any{
			"id":       "h2",
			"path":     filepath.Join(cwd, "src", "math.ts"),
			"lineInfo": map[string]any{"oldStart": float64(1), "oldCount": float64(1), "newStart": float64(1), "newCount": float64(1)},
			"source":   map[string]any{"type": "agentEdit", "prompt_index": float64(1)},
			"oldText":  "old line\n",
			"newText":  "new line\n",
			"patch":    nil,
		},
		// New file hunk.
		map[string]any{
			"id":       "h3",
			"path":     filepath.Join(cwd, "src", "new.ts"),
			"lineInfo": map[string]any{"oldStart": float64(0), "oldCount": float64(0), "newStart": float64(1), "newCount": float64(2)},
			"source":   map[string]any{"type": "agentEdit", "prompt_index": float64(0)},
			"oldText":  nil,
			"newText":  "export const x = 1;\nexport const y = 2;\n",
			"patch":    nil,
		},
		// Non-agent (user) edit must be filtered out.
		map[string]any{
			"id":       "h4",
			"path":     filepath.Join(cwd, "src", "user.ts"),
			"lineInfo": map[string]any{"oldStart": float64(1), "oldCount": float64(0), "newStart": float64(1), "newCount": float64(1)},
			"source":   map[string]any{"type": "user"},
			"oldText":  nil,
			"newText":  "// manual\n",
			"patch":    nil,
		},
		// Legacy hunk with explicit patch string and source.type="agent".
		map[string]any{
			"id":     "h5",
			"path":   "src/legacy.ts",
			"source": map[string]any{"type": "agent"},
			"patch":  "--- a/src/legacy.ts\n+++ b/src/legacy.ts\n@@ -1,1 +1,1 @@\n-a\n+b\n",
		},
	}
	files := grokHunksToCatalogDiffs(cwd, rawHunks)
	if len(files) != 3 {
		t.Fatalf("expected 3 files, got %d: %+v", len(files), files)
	}
	if files[0].Path != "src/math.ts" || files[0].Additions != 3 || files[0].Deletions != 1 || files[0].Status != "modified" {
		t.Fatalf("unexpected math.ts hunk result: %+v", files[0])
	}
	if strings.Count(files[0].Patch, "--- a/src/math.ts") != 1 || !strings.Contains(files[0].Patch, "@@ -2,0 +2,2 @@") || !strings.Contains(files[0].Patch, "@@ -1,1 +1,1 @@") {
		t.Fatalf("unexpected math.ts patch:\n%s", files[0].Patch)
	}
	if files[1].Path != "src/new.ts" || files[1].Additions != 2 || files[1].Deletions != 0 || files[1].Status != "added" {
		t.Fatalf("unexpected new.ts hunk result: %+v", files[1])
	}
	if files[2].Path != "src/legacy.ts" || files[2].Additions != 1 || files[2].Deletions != 1 {
		t.Fatalf("unexpected legacy.ts hunk result: %+v", files[2])
	}
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}
