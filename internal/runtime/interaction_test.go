package runtime

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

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
		if !errors.Is(m.RespondClientRequest(r.RequestID, result, ""), protocol.ErrInvalid) {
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
		result := map[string]any{"outcome": "accepted", "answers": map[string]any{"Edit": []any{"Other"}}, "annotations": map[string]any{"Edit": map[string]any{"notes": text}}}
		if err := m.RespondClientRequest(row.RequestID, result, ""); err != nil {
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
			id := row.RequestID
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
				err := m.RespondClientRequest(id, map[string]any{"outcome": "accepted", "optionId": choice}, "")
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
			if m.RespondClientRequest(id, nil, "again") == nil || len(got) > 0 || len(m.Snapshot().PendingRequests) > 0 {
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
// by a managed driver. Unscoped compatibility replies must resolve uniquely.
type nativeInteractionFixture struct {
	protocol.SessionStore
	row     capri.PendingReq
	replies int
}

func (*nativeInteractionFixture) Info() capri.RuntimeInfo {
	return capri.RuntimeInfo{ID: "native", Available: true}
}
func (n *nativeInteractionFixture) Snapshot() capri.Status {
	return capri.Status{PendingRequests: []capri.PendingReq{n.row}}
}
func (n *nativeInteractionFixture) RespondClientRequest(string, map[string]any, string) error {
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
	n.row = capri.PendingReq{RequestID: pending[0].RequestID, SessionID: "unrelated-native-session", ReceivedAt: 1}
	for _, info := range m.Snapshot().Runtimes {
		if info.ID == "native" && info.Capabilities[capri.ClientResponseCap] {
			t.Fatal("ID-only independent store advertised scoped replies")
		}
	}
	if !errors.Is(m.RespondClientRequest(n.row.RequestID, nil, "cancel"), protocol.ErrNotFound) || managed != 0 || n.replies != 0 {
		t.Fatal("ambiguous ID was routed")
	}
	if err := m.RespondInteraction(capri.ClientResponse{RequestID: n.row.RequestID, SessionID: sid, Error: "cancel"}); err != nil || managed != 1 || n.replies != 0 {
		t.Fatal(err)
	}
	if err := m.RespondInteraction(capri.ClientResponse{RequestID: n.row.RequestID, SessionID: n.row.SessionID, ReceivedAt: 1, InteractionKind: "question", Error: "decline"}); !errors.Is(err, protocol.ErrUnsupported) || n.replies != 0 {
		t.Fatal("scoped response downgraded to legacy write", err)
	}
	if err := m.RespondClientRequest(n.row.RequestID, nil, "cancel"); err != nil || n.replies != 1 {
		t.Fatal(err)
	}
}
