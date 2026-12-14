package server

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestBranchTreeProjectsPreviewsOnly(t *testing.T) {
	var nodes []any
	if err := json.Unmarshal([]byte(`[{"entry":{"id":"u","message":{"role":"user","content":"choose me"}},"children":[{"entry":{"id":"a","message":{"role":"assistant","content":[{"type":"thinking","thinking":"secret"},{"type":"text","text":"reply"},{"type":"image","data":"secret"}]}}},{"entry":{"id":"b","message":{"role":"assistant","content":"alternate"}}}]}]`), &nodes); err != nil {
		t.Fatal(err)
	}
	rows := branchTreeRows(nodes, "b", true)
	raw, _ := json.Marshal(rows)
	if len(rows) != 3 || rows[0].(map[string]any)["forkable"] != true || rows[2].(map[string]any)["depth"] != 1 || rows[2].(map[string]any)["leaf"] != true || strings.Contains(string(raw), "secret") {
		t.Fatal(string(raw))
	}
}
