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
