package runtime

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func answerFor(row capri.PendingReq, result map[string]any) capri.ClientResponse {
	return capri.ClientResponse{SessionID: row.SessionID, RequestID: row.RequestID, ReceivedAt: row.ReceivedAt,
		InteractionKind: row.InteractionKind, Result: result}
}

func TestMinimalPeerClaimsOnlyValidScopedAnswers(t *testing.T) {
	dir := t.TempDir()
	d := &testDriver{kind: "custom"}
	m := newTestManager(dir, d)
	defer m.Shutdown()
	sid := createForTest(t, m, "custom", dir)
	p := d.get(sid)
	got := make(chan protocol.Answer, 34)
	reply := func(a protocol.Answer) error { got <- a; return nil }
	ask := protocol.Interaction{NativeID: "same-native", Title: "Pick", Kind: protocol.Permission, Options: []protocol.Option{{ID: "once", Label: "Same"}, {ID: "always", Label: "Same"}}}
	p.ask(ask, reply)
	p.ask(ask, reply)
	snapshot := m.Snapshot()
	if len(snapshot.PendingRequests) != 1 || !snapshot.Runtimes[0].Capabilities[capri.ClientResponseCap] {
		t.Fatal(snapshot)
	}
	r := snapshot.PendingRequests[0]
	if r.InteractionKind != "permission" || r.PermissionMeta || r.DeadlineAt-r.ReceivedAt != 900000 || r.Event()["deadlineAt"] != r.DeadlineAt {
		t.Fatal(r)
	}
	body := capri.ClientResponse{SessionID: sid, RequestID: r.RequestID, ReceivedAt: r.ReceivedAt, InteractionKind: r.InteractionKind, Result: map[string]any{"outcome": "accepted", "optionId": "once"}}
	wrong := body
	wrong.SessionID = createForTest(t, m, "custom", dir)
	if !errors.Is(m.RespondInteraction(wrong), protocol.ErrNotFound) {
		t.Fatal("cross-session answer")
	}
	wrong = body
	wrong.ReceivedAt++
	if !errors.Is(m.RespondInteraction(wrong), protocol.ErrNotFound) {
		t.Fatal("stale answer")
	}
	for _, mutate := range []func(*capri.ClientResponse){
		func(b *capri.ClientResponse) { b.InteractionKind = "question" },
		func(b *capri.ClientResponse) { b.InteractionKind = "" },
		func(b *capri.ClientResponse) { b.SessionID = "" },
		func(b *capri.ClientResponse) { b.ReceivedAt = 0 },
		func(b *capri.ClientResponse) {
			b.Result = map[string]any{"outcome": "accepted", "optionId": "once", "scope": map[string]any{"kind": "tool", "tool_name": "test"}}
		},
	} {
		wrong = body
		mutate(&wrong)
		if !errors.Is(m.RespondInteraction(wrong), protocol.ErrInvalid) {
			t.Fatal("invalid typed permission", wrong)
		}
	}
	for _, result := range []map[string]any{
		{"outcome": "accepted", "optionId": "foreign"},
		{"outcome": "accepted", "answers": map[string]any{"Pick": []any{"Same"}}},
		{"outcome": "accepted", "optionId": "once", "answers": map[string]any{"Pick": []any{"other"}}},
		{"outcome": "accepted", "optionId": "once", "value": "invalid"},
		{"outcome": "cancelled", "optionId": "once"},
	} {
		if !errors.Is(m.RespondInteraction(answerFor(r, result)), protocol.ErrInvalid) {
			t.Fatal(result)
		}
	}
	if len(got) > 0 || !m.SessionStateOf(sid).AwaitingInput {
		t.Fatal("invalid reply consumed the request")
	}
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			if err := m.RespondInteraction(body); err != nil && !errors.Is(err, protocol.ErrNotFound) {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	p.ask(ask, reply)
	if len(got) != 1 || (<-got).OptionID != "once" || len(m.Snapshot().PendingRequests) != 0 {
		t.Fatal("duplicate or wrong answer")
	}
	p.ask(protocol.Interaction{Kind: "unsupported"}, reply)
	if len(got) != 1 || !(<-got).Cancelled {
		t.Fatal("unknown interaction not cancelled")
	}
	for _, text := range []string{"", "  line one\nline two\n"} {
		p.ask(protocol.Interaction{Title: "Edit", Kind: protocol.Input, AllowInput: true, Multiline: true, Prefill: "  draft\n"}, reply)
		row := m.Snapshot().PendingRequests[0]
		if row.InteractionKind != "editor" || row.Params["prefill"] != "  draft\n" {
			t.Fatal(row)
		}
		result := map[string]any{"outcome": "accepted", "value": text}
		if err := m.RespondInteraction(answerFor(row, result)); err != nil {
			t.Fatal(err)
		}
		if a := <-got; a.Cancelled || a.Value != text {
			t.Fatal(a)
		}
	}
}

func TestApprovalDuringHostedQueue(t *testing.T) {
	for _, mode := range []string{"allow", "reject", "timeout", "reconnect", "failed-write", "cancel", "exit"} {
		t.Run(mode, func(t *testing.T) {
			m, sid, p := queueFixture(t)
			sendForTest(t, m, sid, "first")
			sendForTest(t, m, sid, "second")
			req := protocol.Interaction{Kind: protocol.Permission, NativeID: "id", Options: []protocol.Option{{ID: "allow", Label: "yes"}, {ID: "reject", Label: "no"}}}
			if mode == "timeout" {
				req.Timeout = 100 * time.Millisecond
			}
			got := make(chan protocol.Answer, 3)
			p.ask(req, func(a protocol.Answer) error {
				got <- a
				if mode == "failed-write" {
					return errors.New("broken pipe")
				}
				return nil
			})
			row := m.Snapshot().PendingRequests[0]
			switch mode {
			case "reconnect":
				_, stop := m.Subscribe()
				stop()
				if again := m.Snapshot().PendingRequests[0]; again.ReceivedAt != row.ReceivedAt || again.DeadlineAt != row.DeadlineAt {
					t.Fatal(again)
				}
			case "cancel":
				m.CancelWithMeta(sid, nil)
			case "exit":
				p.Close()
			}
			if mode != "timeout" && mode != "cancel" {
				choice := "allow"
				if mode == "reject" {
					choice = mode
				}
				err := m.RespondInteraction(answerFor(row, map[string]any{"outcome": "accepted", "optionId": choice}))
				if (err != nil) != (mode == "failed-write" || mode == "exit") {
					t.Fatal(err)
				}
			}
			if mode != "exit" {
				select {
				case a := <-got:
					if a.Cancelled != (mode == "timeout" || mode == "cancel") || (mode == "reject") != (a.OptionID == "reject") {
						t.Fatal(a)
					}
				case <-time.After(time.Second):
					t.Fatal("missing answer")
				}
			}
			if m.RespondInteraction(answerFor(row, map[string]any{"outcome": "cancelled"})) == nil || len(got) > 0 || len(m.Snapshot().PendingRequests) > 0 {
				t.Fatal("stale interaction")
			}
			paused := mode == "failed-write" || mode == "cancel" || mode == "exit"
			if !paused {
				p.emit(protocol.Event{Type: protocol.Done, TurnID: "active"})
				for _, want := range []string{"first", "second"} {
					if prompt := nextQueued(t, p.started); prompt.ID != want {
						t.Fatal(prompt)
					}
					p.emit(protocol.Event{Type: protocol.Done, TurnID: want})
				}
			}
			waitQueueIdle(t, m, sid)
			expected := 0
			if paused {
				expected = 2
			}
			if m.SessionStateOf(sid).AwaitingInput || len(p.started) != 0 || len(m.QueueStatus(sid)["entries"].([]any)) != expected {
				t.Fatal(m.QueueStatus(sid))
			}
		})
	}
}

func TestClientResponseCapabilityCheckedAtClaim(t *testing.T) {
	dir := t.TempDir()
	d := &capabilityDriver{caps: map[string]bool{capri.ClientResponseCap: true, capri.Permissions: false}}
	m := newTestManager(dir, d)
	defer m.Shutdown()
	sid := createForTest(t, m, "custom", dir)
	got := make(chan protocol.Answer, 1)
	d.p.ask(protocol.Interaction{Kind: protocol.Permission, Options: []protocol.Option{{ID: "yes", Label: "Yes"}}},
		func(answer protocol.Answer) error { got <- answer; return nil })
	row := m.Snapshot().PendingRequests[0]
	body := capri.ClientResponse{SessionID: sid, RequestID: row.RequestID, ReceivedAt: row.ReceivedAt,
		InteractionKind: row.InteractionKind, Result: map[string]any{"outcome": "accepted", "optionId": "yes"}}
	d.caps[capri.ClientResponseCap] = false
	if err := m.RespondInteraction(body); !errors.Is(err, protocol.ErrUnsupported) || len(got) != 0 || len(m.Snapshot().PendingRequests) != 1 {
		t.Fatal("disabled response claimed card", err)
	}
	d.caps[capri.ClientResponseCap] = true
	if err := m.RespondInteraction(body); err != nil || len(got) != 1 || (<-got).OptionID != "yes" {
		t.Fatal("ordinary confirmation requires no tool policy", err)
	}
}

// A native provider can use any opaque browser ID, including the prefix used
// by a managed driver. The session determines which peer receives the answer.
type nativeInteractionFixture struct {
	protocol.SessionStore
	row     capri.PendingReq
	replies int
}

func (*nativeInteractionFixture) Info() capri.RuntimeInfo {
	return capri.RuntimeInfo{ID: "native", Available: true, Capabilities: map[string]bool{capri.ClientResponseCap: true}}
}
func (n *nativeInteractionFixture) Snapshot() capri.Status {
	return capri.Status{HostSnapshot: capri.HostSnapshot{PendingRequests: []capri.PendingReq{n.row}}}
}
func (n *nativeInteractionFixture) RespondInteraction(body capri.ClientResponse) error {
	if body.SessionID != n.row.SessionID || body.RequestID != n.row.RequestID || body.ReceivedAt != n.row.ReceivedAt || body.InteractionKind != n.row.InteractionKind {
		return protocol.ErrNotFound
	}
	n.replies++
	return nil
}
func (*nativeInteractionFixture) Shutdown()                   {}
func (n *nativeInteractionFixture) HasSession(id string) bool { return id == n.row.SessionID }

func TestOpaqueRequestIDCollision(t *testing.T) {
	dir := t.TempDir()
	d := &testDriver{kind: "custom"}
	n := &nativeInteractionFixture{}
	m := newTestManager(dir, d, n)
	defer m.Shutdown()
	sid := createForTest(t, m, "custom", dir)
	managed := 0
	d.get(sid).ask(protocol.Interaction{Kind: protocol.Input, AllowInput: true}, func(protocol.Answer) error { managed++; return nil })
	_, pending, _ := m.sessions[sid].snapshot()
	n.row = capri.PendingReq{RequestID: pending[0].RequestID, SessionID: "unrelated-native-session", ReceivedAt: 1, InteractionKind: "question"}
	if !errors.Is(m.RespondInteraction(capri.ClientResponse{RequestID: n.row.RequestID, Error: "cancel"}), protocol.ErrInvalid) || managed != 0 || n.replies != 0 {
		t.Fatal("unscoped response was routed")
	}
	cancel := map[string]any{"outcome": "cancelled"}
	if err := m.RespondInteraction(answerFor(pending[0], cancel)); err != nil || managed != 1 || n.replies != 0 {
		t.Fatal(err)
	}
	if err := m.RespondInteraction(answerFor(n.row, cancel)); err != nil || n.replies != 1 || managed != 1 {
		t.Fatal(err)
	}
}

func TestSelectRequiresOptionIDOrExplicitInput(t *testing.T) {
	dir := t.TempDir()
	d := &testDriver{kind: "custom"}
	m := newTestManager(dir, d)
	defer m.Shutdown()
	sid := createForTest(t, m, d.kind, dir)
	var got protocol.Answer
	d.get(sid).ask(protocol.Interaction{Kind: protocol.Question, Title: "Pick", AllowInput: true,
		Options: []protocol.Option{{ID: "opt-1", Label: "one"}}}, func(a protocol.Answer) error { got = a; return nil })
	row := m.Snapshot().PendingRequests[0]
	if row.InteractionKind != "select" || row.Method != "" || row.Params["interactionKind"] != nil || row.Params["deadlineAt"] != nil {
		t.Fatal(row)
	}
	old := map[string]any{"outcome": "accepted", "answers": map[string]any{"Pick": []any{"one"}}}
	if err := m.RespondInteraction(answerFor(row, old)); !errors.Is(err, protocol.ErrInvalid) {
		t.Fatal("label-only result accepted", err)
	}
	if err := m.RespondInteraction(answerFor(row, map[string]any{"outcome": "accepted", "optionId": "opt-1"})); err != nil || got.OptionID != "opt-1" || got.Value != "one" {
		t.Fatal(got, err)
	}
}

func TestQuestionLimitFollowsPromptAndLeavesPermissionsAlone(t *testing.T) {
	for _, seconds := range []float64{0, 1} {
		dir := t.TempDir()
		driver := &testDriver{kind: "example"}
		m := newTestManager(dir, driver)
		defer m.Shutdown()
		sid := createForTest(t, m, driver.kind, dir)
		blocks := []capri.ContentBlock{{"type": "text", "text": "ask"}}
		for _, invalid := range []any{-1.0, 0.5, 86401.0, "0"} {
			_, _, err := m.PromptWithOpts(t.Context(), sid, blocks, capri.PromptOpts{Meta: map[string]any{"questionTimeoutSecs": invalid}})
			if !errors.Is(err, protocol.ErrInvalid) {
				t.Fatal(invalid, err)
			}
		}
		_, _, err := m.PromptWithOpts(t.Context(), sid, blocks, capri.PromptOpts{Meta: map[string]any{"promptId": "one", "questionTimeoutSecs": seconds}})
		if err != nil {
			t.Fatal(err)
		}
		p := driver.get(sid)
		answers := make(chan protocol.Answer, 2)
		reply := func(a protocol.Answer) error { answers <- a; return nil }
		events, unsubscribe := m.Subscribe()
		p.ask(protocol.Interaction{Kind: protocol.Question, Title: "choose", Options: []protocol.Option{{ID: "opt-1", Label: "one"}}}, reply)
		card := m.Snapshot().PendingRequests[0]
		if seconds == 0 {
			if card.DeadlineAt != 0 {
				t.Fatal(card)
			}
			if err := m.RespondInteraction(answerFor(card, map[string]any{"outcome": "accepted", "optionId": "opt-1"})); err != nil {
				t.Fatal(err)
			}
		} else if card.DeadlineAt-card.ReceivedAt != 1000 {
			t.Fatal(card)
		}
		select {
		case answer := <-answers:
			if answer.Cancelled != (seconds > 0) {
				t.Fatal(answer)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("missing question resolution")
		}
		for {
			select {
			case event := <-events:
				if event["type"] != "client_request_resolved" {
					continue
				}
				if event["requestId"] != card.RequestID || event["timedOut"] != (seconds > 0) {
					t.Fatal(event)
				}
			default:
				t.Fatal("missing resolution event")
			}
			break
		}
		unsubscribe()
		p.ask(protocol.Interaction{Kind: protocol.Permission, Title: "allow?", Options: []protocol.Option{{ID: "yes", Label: "yes"}}}, reply)
		permission := m.Snapshot().PendingRequests[0]
		if permission.DeadlineAt-permission.ReceivedAt != 900000 {
			t.Fatal(permission)
		}
	}
}
