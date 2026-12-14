package runtime

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type queueDriver struct {
	testDriver
	p *queuePeer
}

type queuePeer struct {
	*testPeer
	started chan protocol.Prompt
	steered chan protocol.Prompt
	steer   func() (bool, error)
	clear   func() (int, error)
}

func (d *queueDriver) Open(ctx context.Context, opts protocol.OpenOptions, sink protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	peer, result, err := d.testDriver.Open(ctx, opts, sink)
	d.p = &queuePeer{testPeer: peer.(*testPeer), started: make(chan protocol.Prompt, 10), steered: make(chan protocol.Prompt, 10)}
	return d.p, result, err
}
func (p *queuePeer) Start(_ context.Context, prompt protocol.Prompt) error {
	p.started <- prompt
	return nil
}
func (p *queuePeer) Steer(_ context.Context, prompt protocol.Prompt) (bool, error) {
	p.steered <- prompt
	if p.steer != nil {
		return p.steer()
	}
	return true, nil
}
func (p *queuePeer) ClearQueue(context.Context) (int, error) {
	if p.clear != nil {
		return p.clear()
	}
	return 0, nil
}

func queueFixture(t *testing.T) (*Manager, string, *queuePeer) {
	t.Helper()
	dir := t.TempDir()
	d := &queueDriver{testDriver: testDriver{kind: "pi"}}
	m := newTestManager(dir, d)
	t.Cleanup(m.Shutdown)
	id := createForTest(t, m, "pi", dir)
	sendForTest(t, m, id, "active")
	<-d.p.started
	return m, id, d.p
}

func queuedImage(t *testing.T, m *Manager, id, pid, data string) {
	t.Helper()
	_, _, err := m.PromptWithOpts(t.Context(), id, []capri.ContentBlock{{"type": "text", "text": "same"}, {"type": "image", "data": data, "mimeType": "image/png"}}, capri.PromptOpts{Meta: map[string]any{"promptId": pid}})
	if err != nil {
		t.Fatal(err)
	}
}
func nextQueued(t *testing.T, ch <-chan protocol.Prompt) protocol.Prompt {
	t.Helper()
	select {
	case prompt := <-ch:
		return prompt
	case <-time.After(2 * time.Second):
		t.Fatal("queue dispatch stalled")
	}
	return protocol.Prompt{}
}
func waitQueueIdle(t *testing.T, m *Manager, id string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for m.SessionStateOf(id).Busy {
		if time.Now().After(deadline) {
			t.Fatal("turn did not settle", m.QueueStatus(id))
		}
		time.Sleep(time.Millisecond)
	}
}

func TestHostQueueEditReorderAndDispatch(t *testing.T) {
	m, id, p := queueFixture(t)
	queuedImage(t, m, id, "a", "AAA")
	queuedImage(t, m, id, "b", "BBB")
	sendForTest(t, m, id, "c")
	mutate := func(cmd protocol.QueueCommand) error { return m.ControlQueue(t.Context(), id, cmd) }
	if len(p.started) != 0 || len(p.steered) != 0 {
		t.Fatal("follow-up reached native queue")
	}
	p.emit(protocol.Event{Type: protocol.Dequeue})
	for _, ids := range [][]string{{"b", "a"}, {"b", "c", "c"}, {"a", "b", "x"}} {
		if !errors.Is(mutate(protocol.QueueCommand{Action: "reorder", IDs: ids}), protocol.ErrConflict) {
			t.Fatalf("accepted stale order %v", ids)
		}
	}
	if err := mutate(protocol.QueueCommand{Action: "edit", ID: "b", NewText: "edited"}); err != nil {
		t.Fatal(err)
	}
	if err := mutate(protocol.QueueCommand{Action: "remove", ID: "b", ExpectedVersion: 1}); !errors.Is(err, protocol.ErrConflict) {
		t.Fatal(err)
	}
	if err := mutate(protocol.QueueCommand{Action: "reorder", IDs: []string{"b", "c", "a"}}); err != nil {
		t.Fatal(err)
	}
	if err := mutate(protocol.QueueCommand{Action: "remove", ID: "c", ExpectedVersion: 1}); err != nil {
		t.Fatal(err)
	}
	state := m.QueueStatus(id)
	row := state["entries"].([]any)[0].(map[string]any)
	if state["runningPromptId"] != "active" || row["id"] != "b" || row["version"] != int64(2) || row["imageCount"] != 1 || row["text"] != "edited" {
		t.Fatal(state)
	}
	p.emit(protocol.Event{Type: protocol.Done, TurnID: "active"})
	first := nextQueued(t, p.started)
	if first.ID != "b" || first.Behavior != "" || promptText(first) != "edited" || first.Blocks[1]["data"] != "BBB" {
		t.Fatal(first)
	}
	if !errors.Is(mutate(protocol.QueueCommand{Action: "edit", ID: "b", NewText: "late"}), protocol.ErrConflict) {
		t.Fatal("already running entry was edited")
	}
	p.emit(protocol.Event{Type: protocol.Done, TurnID: "active"})
	if m.QueueStatus(id)["runningPromptId"] != "b" {
		t.Fatal("stale terminal advanced queue")
	}
	p.emit(protocol.Event{Type: protocol.Done, TurnID: "b"})
	second := nextQueued(t, p.started)
	if second.ID != "a" || second.Blocks[1]["data"] != "AAA" || promptText(second) != "same" {
		t.Fatal(second)
	}
	p.emit(protocol.Event{Type: protocol.Done, TurnID: "a"})
	if len(p.started) != 0 || m.SessionStateOf(id).Busy {
		t.Fatal("unexpected replay")
	}
}

func TestHostQueueClearDuringSettlement(t *testing.T) {
	m, id, p := queueFixture(t)
	sendForTest(t, m, id, "next")
	p.clear = func() (int, error) { return 0, errors.New("not accepted") }
	if err := m.ControlQueue(t.Context(), id, protocol.QueueCommand{Action: "clear"}); err == nil || len(m.QueueStatus(id)["entries"].([]any)) != 1 {
		t.Fatal("lost queue on RPC rejection")
	}
	p.clear = func() (int, error) {
		p.emit(protocol.Event{Type: protocol.Done})
		return 0, nil
	}
	if err := m.ControlQueue(t.Context(), id, protocol.QueueCommand{Action: "clear"}); err != nil {
		t.Fatal(err)
	}
	waitQueueIdle(t, m, id)
	if len(p.started) != 0 || len(m.QueueStatus(id)["entries"].([]any)) != 0 {
		t.Fatal("settled overtook clear")
	}
}

func TestHostQueueSteerAndLateImage(t *testing.T) {
	m, id, p := queueFixture(t)
	queuedImage(t, m, id, "a", "AAA")
	queuedImage(t, m, id, "b", "BBB")
	promote := protocol.QueueCommand{Action: "interject", ID: "b", ExpectedVersion: 1}
	p.steer = func() (bool, error) { return false, protocol.ErrBusy }
	rejected := promote
	rejected.NewText = "must not stick"
	if !errors.Is(m.ControlQueue(t.Context(), id, rejected), protocol.ErrBusy) {
		t.Fatal("lost rejection")
	}
	<-p.steered
	rows := m.QueueStatus(id)["entries"].([]any)
	if rows[1].(map[string]any)["id"] != "b" || rows[1].(map[string]any)["behavior"] != capri.FollowUp {
		t.Fatal(rows)
	}
	p.steer = nil
	if err := m.ControlQueue(t.Context(), id, promote); err != nil {
		t.Fatal(err)
	}
	sent := nextQueued(t, p.steered)
	if sent.ID != "b" || promptText(sent) != "same" || sent.Behavior != capri.Steer || sent.Blocks[1]["data"] != "BBB" {
		t.Fatal(sent)
	}
	for _, action := range []string{"edit", "remove", "interject", "hold_edit"} {
		if !errors.Is(m.ControlQueue(t.Context(), id, protocol.QueueCommand{Action: action, ID: "b", NewText: "x"}), protocol.ErrUnsupported) {
			t.Fatalf("native steer allowed %s", action)
		}
	}
	if !errors.Is(m.ControlQueue(t.Context(), id, protocol.QueueCommand{Action: "reorder", IDs: []string{"a", "b"}}), protocol.ErrConflict) {
		t.Fatal("moved immutable prefix")
	}
	p.emit(protocol.Event{Type: protocol.SteerDrained, Drained: 1})
	if err := m.ControlQueue(t.Context(), id, protocol.QueueCommand{Action: "clear"}); err != nil {
		t.Fatal(err)
	}
	queuedImage(t, m, id, "after", "CCC")
	events, unsub := m.Subscribe()
	defer unsub()
	p.emit(protocol.Event{Type: protocol.Dequeue, Steered: sent.Blocks})
	for _, kind := range []string{"session_interjection", "image"} {
		select {
		case event := <-events:
			if event["type"] != kind || kind == "image" && event["data"] != "BBB" {
				t.Fatal(event)
			}
		case <-time.After(time.Second):
			t.Fatalf("missing %s", kind)
		}
	}
	state := m.QueueStatus(id)
	if state["runningPromptId"] != "active" || len(state["entries"].([]any)) != 1 {
		t.Fatal(state)
	}
	p.emit(protocol.Event{Type: protocol.Done})
	if got := nextQueued(t, p.started); got.ID != "after" || got.Blocks[1]["data"] != "CCC" {
		t.Fatal(got)
	}
}

func TestHostQueueSettlementDuringSteer(t *testing.T) {
	m, id, p := queueFixture(t)
	queuedImage(t, m, id, "late", "AAA")
	p.steer = func() (bool, error) { p.emit(protocol.Event{Type: protocol.Done}); return true, nil }
	p.clear = func() (int, error) { p.emit(protocol.Event{Type: protocol.SteerDrained, Drained: 1}); return 1, nil }
	if err := m.ControlQueue(t.Context(), id, protocol.QueueCommand{Action: "interject", ID: "late"}); err != nil {
		t.Fatal(err)
	}
	got := nextQueued(t, p.started)
	if got.ID != "late" || got.Blocks[1]["data"] != "AAA" || got.Behavior != "" || len(p.started) != 0 {
		t.Fatal(got)
	}
}

func TestHostQueuePauseOnCancelOrError(t *testing.T) {
	for _, kind := range []protocol.Kind{protocol.Cancelled, protocol.Failed} {
		t.Run(fmt.Sprint(kind), func(t *testing.T) {
			m, id, p := queueFixture(t)
			queuedImage(t, m, id, "saved", "AAA")
			p.emit(protocol.Event{Type: kind})
			waitQueueIdle(t, m, id)
			if len(p.started) != 0 || len(m.QueueStatus(id)["entries"].([]any)) != 1 {
				t.Fatal("paused prompt lost or sent")
			}
			current, _ := m.lookup(id)
			if current.evict(time.Now().Add(time.Hour)) {
				t.Fatal("evicted a peer with a paused follow-up")
			}
			if err := m.ControlQueue(t.Context(), id, protocol.QueueCommand{Action: "interject", ID: "saved"}); err != nil {
				t.Fatal(err)
			}
			got := nextQueued(t, p.started)
			if got.ID != "saved" || got.Behavior != "" || got.Blocks[1]["data"] != "AAA" {
				t.Fatal(got)
			}
		})
	}
}
