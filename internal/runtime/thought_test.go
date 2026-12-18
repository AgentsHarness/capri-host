package runtime

import (
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestThoughtSpanLiveAndHistory(t *testing.T) {
	dir := t.TempDir()
	driver := &testDriver{kind: "codex"}
	manager := newTestManager(dir, driver)
	defer manager.Shutdown()
	id := createForTest(t, manager, "codex", dir)
	sendForTest(t, manager, id, "prompt")
	events, stop := manager.Subscribe()
	defer stop()
	peer := driver.get(id)
	span := protocol.ThoughtSpan{ID: "a", StartMs: 1797531686621}
	peer.emit(protocol.Event{Type: protocol.Thought, Text: "first summary", Thought: span})
	span.EndMs = 1797531686623
	peer.emit(protocol.Event{Type: protocol.Thought, Thought: span})
	peer.emit(protocol.Event{Type: protocol.Thought, Text: "second summary", Thought: protocol.ThoughtSpan{ID: "b"}})
	peer.emit(protocol.Event{Type: protocol.Done})
	for {
		select {
		case ev := <-events:
			if ev["type"] != "thought" || ev["thoughtEndMs"] == nil {
				continue
			}
			if ev["thoughtId"] != "a" || ev["thoughtStartMs"] != span.StartMs || ev["thoughtEndMs"] != span.EndMs || ev["text"] != "" {
				t.Fatal(ev)
			}
		case <-time.After(time.Second):
			t.Fatal("missing live thought completion")
		}
		break
	}
	for _, opts := range []capri.SessionUpdatesOpts{{}, {Detail: capri.DetailLite}} {
		page, err := manager.SessionUpdates(t.Context(), id, dir, opts)
		if err != nil || len(page.Updates) != 4 {
			t.Fatal(err, page.Updates)
		}
		meta := func(index int) map[string]any {
			return page.Updates[index].(map[string]any)["params"].(map[string]any)["_meta"].(map[string]any)
		}
		a, b := meta(1), meta(2)
		if a["thoughtId"] != "a" || a["thoughtStartMs"] != float64(span.StartMs) || a["thoughtEndMs"] != float64(span.EndMs) ||
			b["thoughtId"] != "b" || b["thoughtStartMs"] != nil || b["thoughtEndMs"] != nil || b["streamStartMs"] != a["streamStartMs"] {
			t.Fatal(a, b)
		}
	}
}
