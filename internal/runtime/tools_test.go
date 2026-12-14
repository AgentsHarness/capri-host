package runtime

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func TestToolSnapshotsPublishedWithoutHistoryAmplification(t *testing.T) {
	dir := t.TempDir()
	driver := &testDriver{kind: "pi"}
	manager := newTestManager(dir, driver)
	defer manager.Shutdown()
	id := createForTest(t, manager, "pi", dir)
	sendForTest(t, manager, id, "prompt")
	events, stop := manager.Subscribe()
	defer stop()
	peer := driver.get(id)
	peer.emit(protocol.Event{Type: protocol.ToolCall, Tool: &protocol.Tool{ID: "a", Title: "bash", Status: "in_progress"}})
	for _, text := range []string{"preview-1", "preview-2"} {
		peer.emit(protocol.Event{Type: protocol.ToolUpdate, Tool: &protocol.Tool{ID: "a", Status: "in_progress", RawOutput: text, Extra: map[string]any{"transient": true}}})
	}
	peer.emit(protocol.Event{Type: protocol.ToolUpdate, Tool: &protocol.Tool{ID: "a", Status: "in_progress", RawOutput: "persist-delta"}})
	peer.emit(protocol.Event{Type: protocol.ToolUpdate, Tool: &protocol.Tool{ID: "a", Status: "failed", RawOutput: "terminal"}})
	for _, want := range []string{"preview-1", "preview-2", "persist-delta", "terminal"} {
		for {
			select {
			case e := <-events:
				if e["type"] != "tool_call_update" {
					continue
				}
				if e["toolCallUpdate"].(map[string]any)["rawOutput"] != want {
					t.Fatal(want, e)
				}
			case <-time.After(time.Second):
				t.Fatal("missing live tool update", want)
			}
			break
		}
	}
	data, err := os.ReadFile(filepath.Join(manager.dir, id+".jsonl"))
	if err != nil || bytes.Contains(data, []byte("preview-")) || !bytes.Contains(data, []byte(`"sessionUpdate":"tool_call"`)) || !bytes.Contains(data, []byte("persist-delta")) || !bytes.Contains(data, []byte("terminal")) {
		t.Fatalf("unexpected history %s, err %v", data, err)
	}
}
