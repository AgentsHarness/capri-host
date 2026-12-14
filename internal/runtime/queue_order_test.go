package runtime

import (
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"testing"
	"time"
)

func TestHostedDrainAdoptsBeforeBusyAndUserEcho(t *testing.T) {
	m, id, p := queueFixture(t)
	sendForTest(t, m, id, "next")
	ch, unsubscribe := m.Subscribe()
	defer unsubscribe()
	p.emit(protocol.Event{Type: protocol.Done, TurnID: "active"})
	adopted, busy := false, false
	timeout := time.After(2 * time.Second)
	for {
		select {
		case ev := <-ch:
			switch ev["type"] {
			case "queue_changed":
				params, _ := ev["params"].(map[string]any)
				adopted = params["runningPromptId"] == "next"
			case "busy":
				if !adopted {
					t.Fatal("busy arrived before the FE could adopt the next turn")
				}
				busy = true
			case "user_chunk":
				if !busy || ev["text"] != "next" {
					t.Fatal(ev)
				}
				return
			}
		case <-timeout:
			t.Fatal("next turn did not start")
		}
	}
}
