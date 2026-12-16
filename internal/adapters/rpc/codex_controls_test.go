package rpc

import (
	"slices"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func TestCodexUsageSnapshotsAndResume(t *testing.T) {
	var events []protocol.Event
	p := &peer{sink: protocol.Sink{Emit: func(event protocol.Event) { events = append(events, event) }}}
	update := func(turn string, total, last int64) {
		p.codexEvent("thread/tokenUsage/updated", object{"turnId": turn, "tokenUsage": object{
			"modelContextWindow": 64000, "total": object{"totalTokens": total},
			"last": object{"inputTokens": 90, "outputTokens": 10, "cachedInputTokens": 21, "cacheWriteInputTokens": 7, "reasoningOutputTokens": 5, "totalTokens": last},
		}}, nil)
	}
	update("prior", 900, 100)
	p.codexTurnStarted("live")
	update("prior", 900, 100)
	update("live", 900, 100)
	update("live", 1000, 100)
	update("live", 1000, 100)
	update("live", 1100, 100)
	update("live", 1100, 42)
	if len(events) != 5 || events[0].Usage != nil || events[2].Usage != nil || events[4].Usage != nil || *events[4].Context.Used != 42 {
		t.Fatal("repeated snapshots counted or context missed", events)
	}
	for _, event := range []protocol.Event{events[1], events[3]} {
		delta := event.Usage
		if delta == nil || delta.ModelCalls != 1 || delta.TotalTokens != 100 || delta.InputTokens != 90 || delta.OutputTokens != 10 || delta.ReasoningTokens != 5 || delta.CachedReadTokens != 21 || delta.CacheCreationTokens != 7 {
			t.Fatal("wrong per-call usage", delta)
		}
	}
}

func TestCodexCompactionWaitsForOwnTurn(t *testing.T) {
	for _, tc := range []struct {
		status string
		item   bool
		want   protocol.Kind
	}{
		{"completed", true, protocol.CompactCompleted},
		{"completed", false, protocol.CompactFailed},
		{"failed", true, protocol.CompactFailed},
		{"interrupted", false, protocol.CompactCancelled},
	} {
		job := &codexCompaction{started: make(chan string, 1), done: make(chan protocol.Event, 1)}
		p := &peer{codex: codexState{compact: job}}
		p.codexTurnStarted("compact")
		p.codexTurnCompleted(object{"id": "prior", "status": "completed"})
		p.codexCompactionItem("item/completed", "prior")
		if tc.item {
			p.codexCompactionItem("item/completed", "compact")
		}
		if len(job.done) != 0 {
			t.Fatal("finished before native terminal")
		}
		p.codexTurnCompleted(object{"id": "compact", "status": tc.status, "error": object{"message": "failure"}})
		select {
		case event := <-job.done:
			if event.Type != tc.want || event.Compaction.Reason != "manual" || tc.status == "failed" && event.Text != "failure" {
				t.Fatal(tc, event)
			}
		default:
			t.Fatal("missing compaction result")
		}
	}
}

func TestCodexAutomaticCompactionSettlesBeforeTurn(t *testing.T) {
	for _, tc := range []struct {
		status                string
		completed             bool
		wantCompact, wantTurn protocol.Kind
	}{
		{"completed", true, protocol.CompactCompleted, protocol.Done},
		{"completed", false, protocol.CompactFailed, protocol.Done},
		{"failed", false, protocol.CompactFailed, protocol.Failed},
		{"interrupted", false, protocol.CompactCancelled, protocol.Cancelled},
	} {
		var got []protocol.Kind
		p := &peer{sink: protocol.Sink{Emit: func(event protocol.Event) {
			got = append(got, event.Type)
		}}}
		p.codexTurnStarted("prompt")
		p.codexCompactionItem("item/started", "other")
		p.codexCompactionItem("item/started", "prompt")
		p.codexCompactionItem("item/started", "prompt")
		p.codexCompactionItem("item/completed", "other")
		if tc.completed {
			p.codexCompactionItem("item/completed", "prompt")
		}
		p.codexTurnCompleted(object{"id": "prompt", "status": tc.status})
		p.codexCompactionItem("item/completed", "prompt")
		if !slices.Equal(got, []protocol.Kind{protocol.CompactStarted, tc.wantCompact, tc.wantTurn}) {
			t.Fatal(tc, got)
		}
	}
}

func TestCodexPlanStreamAndSnapshot(t *testing.T) {
	var text string
	p := &peer{sink: protocol.Sink{Emit: func(event protocol.Event) {
		if event.Type == protocol.Text {
			text += event.Text
		}
	}}}
	p.codexEvent("item/plan/delta", object{"itemId": "p", "delta": "first"}, nil)
	p.codexEvent("item/completed", object{"item": object{"type": "plan", "id": "p", "text": "first"}}, nil)
	p.codexEvent("item/completed", object{"item": object{"type": "plan", "id": "next", "text": "second"}}, nil)
	if text != "firstsecond" {
		t.Fatal(text)
	}
}
