package timeline

import (
	"strings"
	"testing"
)

func TestLitePatchCounters(t *testing.T) {
	out := map[string]any{"fileCount": 3, "insertions": 8, "deletions": 4, "path": strings.Repeat("p", 500), "command": strings.Repeat("x", 2400)}
	update := map[string]any{"sessionUpdate": "tool_call_update", "toolFormat": "patch.v1", "rawOutput": out, "content": []any{map[string]any{"type": "content", "content": map[string]any{"type": "text", "text": "patch body"}}}}
	ProjectLiteEnvelope(map[string]any{"params": map[string]any{"update": update}})
	got := update["rawOutput"].(map[string]any)
	if got["fileCount"] != 3 || got["insertions"] != 8 || got["deletions"] != 4 || update["content"] != nil {
		t.Fatalf("lite edit: %v", update)
	}
}
