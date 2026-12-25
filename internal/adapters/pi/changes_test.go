package pi

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/timeline"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestPiSessionChangesOffline(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "session.jsonl")
	header, _ := json.Marshal(object{"type": "session", "id": "pi-diff", "cwd": dir, "version": 3})
	native := string(header) + "\n" +
		`{"id":"a","type":"message","message":{"role":"assistant","stopReason":"toolUse","content":[{"type":"toolCall","id":"w1","name":"write","arguments":{"path":"src/new.ts","content":"export const x = 1\n"}},{"type":"toolCall","id":"e1","name":"edit","arguments":{"path":"src/a.ts","edits":[{"oldText":"a","newText":"A"}]}}]}}` + "\n" +
		`{"id":"r1","parentId":"a","type":"message","message":{"role":"toolResult","toolCallId":"w1","toolName":"write","isError":false,"content":[{"type":"text","text":"wrote"}]}}` + "\n" +
		`{"id":"r2","parentId":"r1","type":"message","message":{"role":"toolResult","toolCallId":"e1","toolName":"edit","isError":false,"content":[{"type":"text","text":"edited"}],"details":{"firstChangedLine":2,"diff":"  1 same\n- 2 a\n+ 2 A"}}}` + "\n"
	if err := os.WriteFile(path, []byte(native), 0o600); err != nil {
		t.Fatal(err)
	}

	driver := Driver{Bin: "/nonexistent/pi"}
	if !driver.Info().Capabilities[capri.CatalogChanges] {
		t.Fatal("pi missing catalog.changes capability")
	}
	res, err := driver.sessionChanges(t.Context(), protocol.HistorySource{ID: "pi_1", NativeID: "pi-diff", Cwd: dir, File: path}, nil)
	if err != nil {
		t.Fatalf("pi sessionChanges failed: %v", err)
	}
	files := res.(object)["files"].([]timeline.SessionDiffFile)
	if len(files) != 2 {
		t.Fatalf("expected 2 changed files, got %+v", files)
	}
	if files[0].Path != "src/new.ts" || files[0].Status != "added" || files[0].Additions != 1 {
		t.Fatalf("unexpected write file: %+v", files[0])
	}
	if files[1].Path != "src/a.ts" || files[1].Additions != 1 || files[1].Deletions != 1 {
		t.Fatalf("unexpected edit file: %+v", files[1])
	}
}
