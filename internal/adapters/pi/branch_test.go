package pi

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func TestPiBranchEmptySession(t *testing.T) {
	driver := Driver{Bin: filepath.Join(t.TempDir(), "must-not-start")}
	for _, action := range []string{"list", "tree"} {
		result, err := driver.Branch(t.Context(), protocol.HistorySource{}, action, "")
		if err != nil || result.Session != nil || action == "list" && result.Data.Messages == nil || action == "tree" && result.Data.Tree == nil {
			t.Fatal(action, result, err)
		}
	}
	if _, err := driver.Branch(t.Context(), protocol.HistorySource{}, "clone", ""); !errors.Is(err, protocol.ErrConflict) {
		t.Fatal("empty clone accepted", err)
	}
}

func TestPiBranchSnapshotAndParent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "original.jsonl")
	cwd, _ := json.Marshal(dir)
	prefix := `{"type":"session","version":3,"id":"original","cwd":` + string(cwd) + `}
{"type":"message","id":"u","message":{"role":"user","content":"question"}}
{"type":"session_info","id":"n","parentId":"u","name":"native title"}
`
	original := []byte(prefix + `{"type":"session_info","id":"later","parentId":"n","name":"latest title"}` + "\n")
	if err := os.WriteFile(path, original, 0600); err != nil {
		t.Fatal(err)
	}
	records := (Driver{SessionsDir: dir}).Discover()
	if len(records) != 1 || records[0].Title != "latest title" {
		t.Fatal(records)
	}
	source := records[0].HistorySource
	source.Limit = int64(len(prefix))
	snapshot := filepath.Join(t.TempDir(), "source.jsonl")
	if err := copySnapshot(source, snapshot); err != nil {
		t.Fatal(err)
	}
	if raw, err := os.ReadFile(snapshot); err != nil || string(raw) != prefix {
		t.Fatal("snapshot escaped the frozen prefix", err)
	}
	wrong := source
	wrong.NativeID = "replaced"
	if err := copySnapshot(wrong, snapshot+"-wrong"); err == nil {
		t.Fatal("foreign source accepted")
	}
	child := source
	child.File = path
	if _, err := saveBranch(t.Context(), nil, snapshot, path, child); !errors.Is(err, os.ErrExist) {
		t.Fatal("file collision not rejected", err)
	}
	child.File = filepath.Join(dir, "child.jsonl")
	size, err := saveBranch(t.Context(), nil, snapshot, path, child)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(child.File)
	var header object
	if err != nil || size != int64(len(raw)) || json.Unmarshal(bytes.SplitN(raw, []byte("\n"), 2)[0], &header) != nil || header["parentSession"] != path {
		t.Fatal(header, size, err)
	}
	if raw, err := os.ReadFile(path); err != nil || !bytes.Equal(raw, original) {
		t.Fatal("source changed", err)
	}
}
