package pi

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestBranchTreeProjectsPreviewsOnly(t *testing.T) {
	var nodes []any
	if err := json.Unmarshal([]byte(`[{
        "entry":{"id":"u","message":{"role":"user","content":"choose me"}},
        "children":[
            {"entry":{"id":"a","message":{"role":"assistant","content":[
                {"type":"thinking","thinking":"secret"},{"type":"text","text":"reply"},{"type":"image","data":"secret"}
            ]}}},
            {"entry":{"id":"b","message":{"role":"assistant","content":"alternate"}},"children":[
                {"entry":{"id":"tool","message":{"role":"toolResult","toolName":"read","content":"secret"}}},
                {"entry":{"id":"new","message":{"role":"user","content":"secret"}}}
            ]}
        ]
    }]`), &nodes); err != nil {
		t.Fatal(err)
	}
	path := branchPath{leaf: "b", entries: map[string]branchNode{"u": {user: true}, "a": {}, "b": {}, "tool": {}}}
	rows := path.branchTreeRows(nodes)
	raw, _ := json.Marshal(rows)
	if len(rows) != 4 || !rows[0].Forkable || rows[1].Text != "reply" || rows[2].Depth != 1 || !rows[2].Leaf ||
		rows[3].Text != "read" || rows[3].Depth != 1 || strings.Contains(string(raw), "secret") {
		t.Fatal(string(raw))
	}
}

func TestBranchMessagesUseFrozenUserPreviews(t *testing.T) {
	path := branchPath{entries: map[string]branchNode{"u": {user: true}, "a": {}}}
	preview := strings.Repeat("问", 180)
	messages := path.branchMessages([]any{
		object{"entryId": "new", "text": "outside snapshot"},
		object{"entryId": "a", "text": "assistant"},
		object{"entryId": "u", "text": "  " + preview + "extra"},
	})
	if len(messages) != 1 || messages[0].EntryID != "u" || messages[0].Text != preview {
		t.Fatal(messages)
	}
}
