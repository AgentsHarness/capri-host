package pi

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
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

func TestPiCompactRejectionClassification(t *testing.T) {
	if os.Getenv("CAPRI_PI_COMPACT_FIXTURE") == "1" {
		scanner := bufio.NewScanner(os.Stdin)
		encoder := json.NewEncoder(os.Stdout)
		for scanner.Scan() {
			var frame object
			if json.Unmarshal(scanner.Bytes(), &frame) != nil {
				return
			}
			switch frame["type"] {
			case "compact":
				msg := "Nothing to compact (session too small)"
				if frame["customInstructions"] == "bad" {
					msg = "Invalid compaction instructions"
				} else if frame["customInstructions"] == "upstream" {
					msg = "provider rate limit"
				}
				_ = encoder.Encode(object{"type": "response", "id": frame["id"], "success": false, "error": msg})
			case "get_state":
				// Block until stdin closes to exercise context cancellation.
				time.Sleep(5 * time.Second)
			}
		}
		return
	}
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	client, err := stdio.Spawn(bin, t.TempDir(), []string{"CAPRI_PI_COMPACT_FIXTURE=1"}, []string{"-test.run=^TestPiCompactRejectionClassification$"}, func(*stdio.Client, object) {})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	p := &peer{Client: client, nativeID: "pi-1"}

	if _, err := p.Compact(ctx, ""); err == nil {
		t.Fatal("expected small-session compaction error")
	} else {
		var he *protocol.HTTPError
		if !errors.As(err, &he) || he.Code != http.StatusConflict || he.Msg != "Nothing to compact (session too small)" {
			t.Fatalf("small session compact err = %T %v, want HTTPError(409)", err, err)
		}
	}

	if _, err := p.Compact(ctx, "bad"); err == nil {
		t.Fatal("expected invalid compaction error")
	} else {
		var he *protocol.HTTPError
		if !errors.As(err, &he) || he.Code != http.StatusBadRequest {
			t.Fatalf("invalid compact err = %T %v, want HTTPError(400)", err, err)
		}
	}

	if _, err := p.Compact(ctx, "upstream"); err == nil {
		t.Fatal("expected upstream rejection error")
	} else {
		var rejected *stdio.Rejection
		if !errors.As(err, &rejected) || rejected.Message != "provider rate limit" {
			t.Fatalf("other compact rejection = %T %v, want *stdio.Rejection", err, err)
		}
	}

	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, err := p.readSession(canceled, object{"action": "state"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled readSession err = %v, want context.Canceled", err)
	}
}
