package runtime

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestStallProgressAndBlockers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		driver := &censusDriver{testDriver: testDriver{kind: "codex"}}
		m := newTestManager(dir, driver)
		defer m.Shutdown()
		id := createForTest(t, m, "codex", dir)
		sendForTest(t, m, id, "one")
		p := driver.get(id)
		check := func(delay time.Duration, want bool) string {
			t.Helper()
			time.Sleep(delay)
			synctest.Wait()
			stall := m.SessionStateOf(id).StallID
			if (stall != "") != want {
				t.Fatalf("stall=%q want alert=%t", stall, want)
			}
			return stall
		}
		check(4*time.Minute, false)
		p.emit(protocol.Event{Type: protocol.Text, Text: "working"})
		check(4*time.Minute, false)
		p.emit(protocol.Event{Type: protocol.Usage})
		first := check(time.Minute, true)
		if check(6*time.Minute, true) != first {
			t.Fatal("repeated alert")
		}
		p.emit(protocol.Event{Type: protocol.StreamDelta, Text: "thinking"})
		check(0, false)
		if !errors.Is(m.RecoverStall(t.Context(), capri.RecoverStallRequest{SessionID: id, StallID: first}), protocol.ErrConflict) {
			t.Fatal("accepted stale recovery")
		}
		for _, key := range []string{"a", "b"} {
			p.emit(protocol.Event{Type: protocol.ToolCall, Tool: &protocol.Tool{ID: key, Status: "in_progress"}})
		}
		p.emit(protocol.Event{Type: protocol.ToolUpdate, Tool: &protocol.Tool{ID: "a", Status: "completed"}})
		check(6*time.Minute, false)
		p.emit(protocol.Event{Type: protocol.ToolUpdate, Tool: &protocol.Tool{ID: "b", Status: "failed"}})
		check(5*time.Minute, true)
		task := &capri.ActivityTask{TaskID: "job"}
		p.emit(protocol.Event{Type: protocol.TaskBackgrounded, Task: task})
		check(6*time.Minute, false)
		p.emit(protocol.Event{Type: protocol.TaskCompleted, Task: task})
		child := &capri.ActivitySubagent{SubagentID: "child"}
		p.emit(protocol.Event{Type: protocol.SubagentSpawned, Subagent: child})
		check(6*time.Minute, false)
		p.emit(protocol.Event{Type: protocol.SubagentFinished, Subagent: child})
		p.emit(protocol.Event{Type: protocol.CompactStarted, Compaction: &protocol.Compaction{Reason: "auto"}})
		check(6*time.Minute, false)
		p.emit(protocol.Event{Type: protocol.CompactCompleted, Compaction: &protocol.Compaction{Reason: "auto"}})
		check(5*time.Minute, true)
		p.ask(protocol.Interaction{Kind: protocol.Input, AllowInput: true}, func(protocol.Answer) error { return nil })
		check(6*time.Minute, false)
		pending := m.Snapshot().PendingRequests[0]
		if err := m.RespondInteraction(capri.ClientResponse{SessionID: id, RequestID: pending.RequestID, ReceivedAt: pending.ReceivedAt, InteractionKind: pending.InteractionKind, Error: "cancelled"}); err != nil {
			t.Fatal(err)
		}
		check(4*time.Minute, false)
		if check(time.Minute, true) == first {
			t.Fatal("reused expired alert")
		}
		p.emit(protocol.Event{Type: protocol.Done})
		check(6*time.Minute, false)
	})
}

func TestRecoverStallOnceWithQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, id, p := queueFixture(t)
		sendForTest(t, m, id, "follow-up")
		time.Sleep(5 * time.Minute)
		synctest.Wait()
		req := capri.RecoverStallRequest{SessionID: id, StallID: m.SessionStateOf(id).StallID}
		results := make(chan error, 2)
		for range 2 {
			go func() { results <- m.RecoverStall(t.Context(), req) }()
		}
		a, b := <-results, <-results
		if a != nil {
			a, b = b, a
		}
		if a != nil || !errors.Is(b, protocol.ErrConflict) {
			t.Fatalf("results %v %v", a, b)
		}
		next := nextQueued(t, p.started)
		if next.ID == "active" || promptText(next) != "继续" || len(p.started) != 0 {
			t.Fatal(next)
		}
		p.emit(protocol.Event{Type: protocol.Done})
		if nextQueued(t, p.started).ID != "follow-up" {
			t.Fatal("lost queue")
		}
	})
}

type unconfirmedPeer struct{ *testPeer }

func (p unconfirmedPeer) Cancel(context.Context) error { return nil }

func TestStallNaturalCompletionWins(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, id, p := queueFixture(t)
		current, _ := m.lookup(id)
		current.mu.Lock()
		current.peer = unconfirmedPeer{p.testPeer}
		current.mu.Unlock()
		time.Sleep(5 * time.Minute)
		synctest.Wait()
		req := capri.RecoverStallRequest{SessionID: id, StallID: m.SessionStateOf(id).StallID}
		result := make(chan error, 1)
		go func() { result <- m.RecoverStall(t.Context(), req) }()
		synctest.Wait()
		p.emit(protocol.Event{Type: protocol.Done})
		if err := <-result; !errors.Is(err, protocol.ErrConflict) || p.calls != 0 || m.SessionStateOf(id).Busy {
			t.Fatalf("natural completion restarted turn: %v", err)
		}
	})
}

func TestRecoverStallRequiresCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, id, p := queueFixture(t)
		current, _ := m.lookup(id)
		current.mu.Lock()
		current.peer = unconfirmedPeer{p.testPeer}
		current.mu.Unlock()
		time.Sleep(5 * time.Minute)
		synctest.Wait()
		req := capri.RecoverStallRequest{SessionID: id, StallID: m.SessionStateOf(id).StallID}
		if err := m.RecoverStall(t.Context(), req); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		p.emit(protocol.Event{Type: protocol.Cancelled})
		if p.calls != 0 || m.SessionStateOf(id).Busy {
			t.Fatal("late cancellation restarted turn")
		}
	})
}
