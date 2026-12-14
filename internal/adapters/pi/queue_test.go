package pi

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestPiQueueRPCPeer(t *testing.T) {
	if os.Getenv("CAPRI_TEST_PI_QUEUE") != "1" {
		return
	}
	scanner := bufio.NewScanner(os.Stdin)
	out := json.NewEncoder(os.Stdout)
	for scanner.Scan() {
		var msg object
		if json.Unmarshal(scanner.Bytes(), &msg) != nil {
			os.Exit(1)
		}
		reply := object{"type": "response", "id": msg["id"], "success": true}
		switch msg["type"] {
		case "steer":
			images := stdio.List(msg["images"])
			if msg["streamingBehavior"] != nil || msg["message"] != "same" || len(images) != 2 || stdio.Map(images[0])["data"] != "AAA" || stdio.Map(images[1])["data"] != "BBB" {
				os.Exit(1)
			}
			out.Encode(object{"type": "queue_update", "steering": []string{"same"}})
			reply["data"] = object{"disposition": "queued"}
		case "clear_queue":
			out.Encode(object{"type": "queue_update", "steering": []string{}})
			reply["data"] = object{"steering": []string{"same"}, "followUp": []string{}}
		default:
			os.Exit(1)
		}
		out.Encode(reply)
	}
	os.Exit(0)
}

func TestPiQueueRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	events := make(chan protocol.Event, 4)
	p := &peer{sink: protocol.Sink{Emit: func(e protocol.Event) { events <- e }}}
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	client, err := stdio.Spawn(bin, t.TempDir(), []string{"CAPRI_TEST_PI_QUEUE=1"}, []string{"-test.run=^TestPiQueueRPCPeer$"}, p.receive)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	p.Client = client
	ok, err := p.Steer(ctx, protocol.Prompt{Behavior: capri.Steer, Blocks: []capri.ContentBlock{{"type": "text", "text": "same"}, {"type": "image", "data": "AAA", "mimeType": "image/png"}, {"type": "image", "data": "BBB", "mimeType": "image/jpeg"}}})
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	if count, err := p.ClearQueue(ctx); err != nil || count != 1 {
		t.Fatal(count, err)
	}
	select {
	case e := <-events:
		if e.Type != protocol.SteerDrained || e.Drained != 1 {
			t.Fatal(e)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestPiQueueDeliveryUsesNormalizedImages(t *testing.T) {
	var events []protocol.Event
	p := &peer{sink: protocol.Sink{Emit: func(e protocol.Event) { events = append(events, e) }}}
	feed := func(parts any) {
		p.receive(nil, object{"type": "message_start", "message": object{"role": "user", "content": parts}})
	}
	feed("initial")
	feed([]any{object{"type": "text", "text": "expanded"}, object{"type": "image", "mimeType": "image/jpeg", "data": "resized"}})
	p.receive(nil, object{"type": "agent_settled"})
	feed("next")
	if len(events) != 2 || events[0].Type != protocol.Dequeue || len(events[0].Steered) != 2 || events[0].Steered[1]["data"] != "resized" || events[1].Type != protocol.Done {
		t.Fatal(events)
	}
}
