package acp

import (
	"bytes"
	"testing"
)

type queueBuffer struct{ bytes.Buffer }

func (*queueBuffer) Close() error { return nil }

func TestNativeQueueWriteReservation(t *testing.T) {
	b := &Bridge{sessions: map[string]*SessionState{"s": {}}, queueSnapshots: map[string]map[string]any{"s": {"entries": []any{map[string]any{"id": "q", "version": int64(1)}}}}}
	params := map[string]any{"sessionId": "s", "id": "q", "newText": "updated", "expectedVersion": int64(1)}
	if _, err := b.notifyQueue("x.ai/queue/edit", params); err == nil || len(b.queueEdits["s"]) > 0 {
		t.Fatal("failed write retained a reservation")
	}
	pipe := new(queueBuffer)
	b.stdin = pipe
	params["expectedVersion"] = int64(0)
	for _, op := range []string{"edit", "remove", "interject"} {
		if _, err := b.notifyQueue("x.ai/queue/"+op, params); err == nil {
			t.Fatalf("stale %s", op)
		}
	}
	if pipe.Len() != 0 {
		t.Fatal(pipe.String())
	}
	params["expectedVersion"] = int64(1)
	if _, err := b.notifyQueue("x.ai/queue/edit", params); err != nil {
		t.Fatal(err)
	}
	for _, op := range []string{"edit", "remove", "interject"} {
		if _, err := b.notifyQueue("x.ai/queue/"+op, params); err == nil {
			t.Fatalf("pending %s", op)
		}
	}
	if bytes.Count(pipe.Bytes(), []byte("\n")) != 1 {
		t.Fatal(pipe.String())
	}
}
