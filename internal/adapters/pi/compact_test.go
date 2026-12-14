package pi

import (
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func TestPiCompactionEvents(t *testing.T) {
	var events []protocol.Event
	p := peer{sink: protocol.Sink{Emit: func(event protocol.Event) { events = append(events, event) }}}
	p.receive(nil, object{"type": "compaction_start", "reason": "overflow"})
	p.receive(nil, object{"type": "compaction_end", "reason": "overflow", "willRetry": true, "result": object{
		"tokensBefore": 32000.0, "estimatedTokensAfter": 1024.0, "usage": object{"input": 99.0, "output": 1.0},
	}})
	p.receive(nil, object{"type": "compaction_end", "reason": "manual", "aborted": true})
	p.receive(nil, object{"type": "compaction_end", "reason": "threshold", "errorMessage": "failed"})
	if len(events) != 4 || events[0].Type != protocol.CompactStarted || events[1].Type != protocol.CompactCompleted || events[2].Type != protocol.CompactCancelled || events[3].Type != protocol.CompactFailed {
		t.Fatal(events)
	}
	end := events[1]
	if end.Compaction.Reason != "overflow" || !end.Compaction.WillRetry || end.Compaction.TokensBefore != 32000 || end.Compaction.TokensAfter != 1024 || end.Context == nil || end.Context.Used != nil || end.Usage.TotalTokens != 100 {
		t.Fatal(end)
	}
	if events[2].Context != nil || events[3].Context != nil || events[3].Text != "failed" {
		t.Fatal(events)
	}
}
