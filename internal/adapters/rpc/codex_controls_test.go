package rpc

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func TestCodexPredictionFencedJSON(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want string
		ok   bool
	}{
		{`{"suggestion":"run tests"}`, "run tests", true},
		{"```json\n{\"suggestion\":\" run tests \"}\n```", "run tests", true},
		{"```\n{\"suggestion\":\"follow up\"}\n```", "follow up", true},
		{"```json\n{\"suggestion\":null}\n```", "", false},
		{"```json\nnot json\n```", "", false},
		{"```json\n{\"suggestion\":\"a\"}\n```\nextra", "", false},
		{"plain text", "", false},
	} {
		got, ok := parsePredictionSuggestion(tc.raw)
		if got != tc.want || ok != tc.ok {
			t.Errorf("parsePredictionSuggestion(%q) = (%q, %v), want (%q, %v)", tc.raw, got, ok, tc.want, tc.ok)
		}
	}
}

func TestCodexSubmissionsUnmaterializedAndCanceled(t *testing.T) {
	if os.Getenv("CAPRI_CODEX_SUBMISSIONS_FIXTURE") == "1" {
		scanner := bufio.NewScanner(os.Stdin)
		encoder := json.NewEncoder(os.Stdout)
		for scanner.Scan() {
			var frame object
			if json.Unmarshal(scanner.Bytes(), &frame) != nil {
				return
			}
			params := stdio.Map(frame["params"])
			if frame["method"] == "thread/queue/list" && params["threadId"] == "draft-thread" {
				_ = encoder.Encode(object{
					"id": frame["id"],
					"error": object{
						"code":    -32600,
						"message": "thread draft-thread is not materialized yet; includeTurns is unavailable before first user message",
					},
				})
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
	client, err := stdio.Spawn(bin, t.TempDir(), []string{"CAPRI_CODEX_SUBMISSIONS_FIXTURE=1"}, []string{"-test.run=^TestCodexSubmissionsUnmaterializedAndCanceled$"}, func(*stdio.Client, object) {})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	p := &peer{id: "draft-thread", client: client}
	res, err := p.codexSubmissions(ctx, object{"limit": float64(100)})
	if err != nil {
		t.Fatalf("unmaterialized submissions/read returned error: %v", err)
	}
	page, ok := res.(object)
	if !ok || len(stdio.List(page["data"])) != 0 {
		t.Fatalf("expected empty submissions page, got %#v", res)
	}

	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, err := p.codexSubmissions(canceled, object{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestCodexPredictionSample(t *testing.T) {
	var events []protocol.Event
	p := &peer{id: "thread", sink: protocol.Sink{Emit: func(e protocol.Event) { events = append(events, e) }}}
	p.codex.completedTurn = "latest"
	p.codex.modelProvider = "openai"
	update := func(text string) {
		p.emitPrediction("latest", object{"sourceTurnId": "latest", "text": text})
	}
	const suggested = `{"suggestion":" run tests ","confidence_score":0.8}`
	update(suggested)
	p.codex.predictionTurn = "latest"
	p.emitPrediction("latest", object{"sourceTurnId": "older", "text": suggested})
	update("plain text")
	update(`{"suggestion":null}`)
	update(`{"suggestion":true}`)
	update(`{"suggestion":" "}`)
	p.codex.plan = new(true)
	update(suggested)
	p.codex.plan = new(false)
	update(suggested)
	p.codexTurnStarted("next")
	update(suggested)
	if len(events) != 1 || events[0].Type != protocol.Prediction || events[0].PredictionTurnID != "latest" || events[0].Text != "run tests" {
		t.Fatal(events)
	}
}

func TestCodexReasoningNotifications(t *testing.T) {
	var events []protocol.Event
	p := &peer{sink: protocol.Sink{Emit: func(e protocol.Event) { events = append(events, e) }}}
	item := object{"id": "r", "type": "reasoning", "summary": []any{"summary"}}
	p.codexEvent("item/started", object{"turnId": "one", "item": item, "startedAtMs": float64(1797531686621)}, nil)
	p.codexEvent("item/reasoning/summaryTextDelta", object{"turnId": "one", "itemId": "r", "delta": "summary"}, nil)
	p.codexEvent("item/completed", object{"turnId": "one", "item": item, "completedAtMs": float64(1797531686623)}, nil)
	p.codexEvent("item/completed", object{"turnId": "two", "item": item, "completedAtMs": float64(1797531809997)}, nil)
	if len(events) != 3 || events[0].Text != "summary" || events[0].Thought.EndMs != 0 || events[1].Text != "" ||
		events[1].Thought != (protocol.ThoughtSpan{ID: "r", StartMs: 1797531686621, EndMs: 1797531686623}) ||
		events[2].Text != "summary" || events[2].Thought.StartMs != 0 {
		t.Fatal(events)
	}
}

func TestCodexStreamStartAndReasoningTextDelta(t *testing.T) {
	var events []protocol.Event
	p := &peer{sink: protocol.Sink{Emit: func(e protocol.Event) { events = append(events, e) }}}
	p.codexEvent("item/started", object{"turnId": "t1", "item": object{"id": "r1", "type": "reasoning"}, "startedAtMs": float64(1000)}, nil)
	p.codexEvent("item/reasoning/textDelta", object{"turnId": "t1", "itemId": "r1", "delta": "raw"}, nil)
	p.codexEvent("item/started", object{"turnId": "t1", "item": object{"id": "m1", "type": "agentMessage"}, "startedAtMs": float64(2500)}, nil)
	p.codexEvent("item/agentMessage/delta", object{"turnId": "t1", "itemId": "m1", "delta": "answer"}, nil)
	p.codexEvent("item/completed", object{"turnId": "t1", "item": object{"id": "m1", "type": "agentMessage"}, "completedAtMs": float64(3100)}, nil)
	if len(events) != 2 {
		t.Fatalf("events = %+v, want 2", events)
	}
	if events[0].Type != protocol.StreamDelta || events[0].Text != "raw" || events[0].StreamStartMs != 1000 {
		t.Fatalf("event[0] = %+v", events[0])
	}
	if events[1].Type != protocol.Text || events[1].Text != "answer" || events[1].StreamStartMs != 2500 {
		t.Fatalf("event[1] = %+v", events[1])
	}
}

func TestCodexArchiveUnfinishedTail(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		completedAt, duration any
		want                  string
	}{
		{"open in another app", nil, nil, "incomplete"},
		{"explicit cancellation", float64(42), nil, "cancelled"},
		{"immediate cancellation", nil, float64(0), "cancelled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var replay archiveReplay
			replay.codexEvents([]object{
				{"id": "previous", "status": "interrupted"},
				{"id": "latest", "status": "interrupted", "startedAt": float64(42), "completedAt": tc.completedAt, "durationMs": tc.duration},
			}, 0)
			var reasons []string
			for _, row := range replay.rows {
				update := stdio.Map(stdio.Map(row["params"])["update"])
				reasons = append(reasons, stdio.Text(update["stop_reason"]))
			}
			if !slices.Equal(reasons, []string{"cancelled", tc.want}) {
				t.Fatal(reasons)
			}
		})
	}
}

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
