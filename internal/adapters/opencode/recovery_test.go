package opencode

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestOpenCodeEarlyInboxEvents(t *testing.T) {
	for _, tc := range []struct {
		name, event string
		steer       bool
		want        []protocol.Kind
	}{
		{"start", "delivered", false, nil},
		{"steer", "delivered", true, []protocol.Kind{protocol.SteerDrained, protocol.Dequeue}},
		{"cancel", "cancelled", true, []protocol.Kind{protocol.SteerCancelled}},
		{"demote", "delivery.changed", true, []protocol.Kind{protocol.SteerCancelled}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var p *peer
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				p.handleEvent(ocEvent{Type: "session.inbox.enqueued", Data: json.RawMessage(`{"inboxID":"native","item":{"type":"user","delivery":"steer","payload":{"text":"mine"}}}`)})
				p.handleEvent(ocEvent{Type: "session.inbox." + tc.event, Data: json.RawMessage(`{"inboxID":"native","delivery":"queue"}`)})
				fmt.Fprint(w, `{"data":{"id":"native"}}`)
			}))
			defer srv.Close()
			var got []protocol.Kind
			p = newPeer(&Driver{BaseURL: srv.URL}, "pub", "", ocSessionInfo{ID: "ses_test"}, protocol.Sink{Emit: func(ev protocol.Event) {
				if ev.Type != protocol.InboxUpdated {
					got = append(got, ev.Type)
				}
				if ev.Type == protocol.Dequeue && (ev.Submission == nil || ev.Submission.ID != "client" || ev.Steered[0]["text"] != "mine") {
					t.Errorf("wrong steer: %+v", ev)
				}
			}})
			prompt := protocol.Prompt{ID: "client", Blocks: []capri.ContentBlock{{"type": "text", "text": "mine"}}}
			if tc.steer {
				if ok, err := p.Steer(t.Context(), prompt); err != nil || !ok {
					t.Fatal(ok, err)
				}
			} else if err := p.Start(t.Context(), prompt); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, tc.want) || len(p.steers) != 0 || len(p.ownPromptIDs) != 0 {
				t.Fatalf("early event left incorrect ownership: events=%v steers=%v own=%v", got, p.steers, p.ownPromptIDs)
			}
		})
	}
}

func TestOpenCodeRecoverDurableGapOnce(t *testing.T) {
	reading := make(chan struct{})
	resume := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/experimental/session/ses_test/log":
			if r.URL.Query().Get("after") != "0" || r.URL.Query().Get("follow") != "false" {
				t.Errorf("wrong log cursor: %s", r.URL)
			}
			close(reading)
			select {
			case <-resume:
			case <-r.Context().Done():
				return
			}
			fmt.Fprint(w, `data: {"type":"session.inbox.delivered","durable":{"seq":1},"data":{"inboxID":"nudge"}}

data: {"type":"session.execution.failed","durable":{"seq":2},"data":{"error":{"message":"provider failed"}}}

`)
		case "/api/session/ses_test":
			fmt.Fprint(w, `{"data":{"id":"ses_test","outcome":"failed"}}`)
		default:
			fmt.Fprint(w, `{"data":[]}`)
		}
	}))
	defer srv.Close()
	var events []protocol.Event
	p := newPeer(&Driver{BaseURL: srv.URL}, "pub", "", ocSessionInfo{ID: "ses_test"}, protocol.Sink{Emit: func(e protocol.Event) {
		if e.Type != protocol.InboxUpdated {
			events = append(events, e)
		}
	}})
	defer p.Close()
	p.turnID = "active"
	p.steers = []steerEntry{{inboxID: "nudge", promptID: "queued", blocks: []capri.ContentBlock{{"type": "text", "text": "nudge"}}}}
	p.lastSeq = new(int64)
	p.recoverStream(t.Context())
	select {
	case <-reading:
	case <-time.After(time.Second):
		t.Fatal("missing log read")
	}
	var same ocEvent
	if err := json.Unmarshal([]byte(`{"type":"session.execution.failed","durable":{"seq":2}}`), &same); err != nil {
		t.Fatal(err)
	}
	p.handleEvent(same)
	close(resume)
	if err := p.awaitStream(t.Context()); err != nil {
		t.Fatal(err)
	}
	p.turnID = "later"
	p.handleEvent(same)
	if len(events) != 3 || events[0].Type != protocol.SteerDrained || events[1].Type != protocol.Dequeue || events[2].Type != protocol.Failed || events[2].TurnID != "active" || events[2].Text != "provider failed" || p.turnID != "later" {
		t.Fatalf("events replayed out of order or more than once: %+v", events)
	}
}

func TestOpenCodeRecoverBusyAndInteractions(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/session/active":
			fmt.Fprint(w, `{"data":{"ses_test":{"type":"running"}}}`)
		case "/api/session/ses_test":
			fmt.Fprint(w, `{"data":{"id":"ses_test","outcome":"succeeded"}}`)
		case "/api/session/ses_test/message/delivered":
			fmt.Fprint(w, `{"data":{"id":"delivered","type":"user"}}`)
		case "/api/session/ses_test/permission":
			fmt.Fprint(w, `{"data":[{"id":"new","action":"shell"}]}`)
		case "/api/session/ses_test/inbox":
			fmt.Fprint(w, `{"data":[{"id":"external","type":"user","delivery":"queue"}]}`)
		default:
			fmt.Fprint(w, `{"data":[]}`)
		}
	}))
	defer srv.Close()
	var asked, withdrawn, delivered []string
	p := newPeer(&Driver{BaseURL: srv.URL}, "pub", "", ocSessionInfo{ID: "ses_test"}, protocol.Sink{
		Emit: func(e protocol.Event) {
			if e.Type == protocol.Dequeue {
				delivered = append(delivered, e.Submission.ID)
			}
		},
		Ask:                 func(req protocol.Interaction, _ func(protocol.Answer) error) { asked = append(asked, req.NativeID) },
		WithdrawInteraction: func(id string) { withdrawn = append(withdrawn, id) },
	})
	defer p.Close()
	p.turnID = "active"
	p.steers = []steerEntry{{inboxID: "delivered", promptID: "first"}, {inboxID: "unknown", promptID: "second"}}
	p.handleEvent(ocEvent{Type: "permission.asked", Data: json.RawMessage(`{"id":"old","action":"read"}`)})
	p.recoverStream(t.Context())
	if err := p.awaitStream(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(delivered, []string{"first"}) || len(p.steers) != 1 || p.steers[0].promptID != "second" {
		t.Fatalf("missing inbox rows require delivery evidence: delivered=%v tracked=%v", delivered, p.steers)
	}
	if p.turnID != "active" || !slices.Equal(asked, []string{"perm:old", "perm:new"}) || !slices.Equal(withdrawn, []string{"perm:old"}) || len(p.inbox) != 1 || p.inbox[0].ID != "external" {
		t.Fatalf("turn=%s asked=%v withdrawn=%v inbox=%v", p.turnID, asked, withdrawn, p.inbox)
	}
}

func TestSessionConflictCode(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		fmt.Fprintf(w, `{"code":%q,"message":"conflict"}`, r.URL.Query().Get("code"))
	}))
	defer srv.Close()
	d := New("", nil)
	d.BaseURL = srv.URL
	for code, want := range map[string]error{"session_in_use": protocol.ErrSessionInUse, "busy": protocol.ErrConflict} {
		err := d.getData(t.Context(), false, "/api/session/ses_test?code="+code, nil)
		if !errors.Is(mapAPIError(err), want) {
			t.Errorf("%s: got %v, want %v", code, err, want)
		}
	}
}

func TestOpenCodeOpenModelSnapshot(t *testing.T) {
	updates := make(chan struct{})
	var once sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/event":
			fmt.Fprint(w, ": ready\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-updates:
			case <-r.Context().Done():
				return
			}
			for i := range 250 {
				fmt.Fprintf(w, "data: "+`{"type":"session.model.selected","data":{"sessionID":"ses_test","model":{"providerID":"test","id":"m%d","variant":"v%d"}}}`+"\n\n", i%2, i%2)
				w.(http.Flusher).Flush()
			}
			<-r.Context().Done()
		case "/api/session/ses_test":
			fmt.Fprint(w, `{"data":{"id":"ses_test","model":{"providerID":"test","id":"m0","variant":"v0"}}}`)
		case "/api/model":
			once.Do(func() { close(updates) })
			fmt.Fprint(w, `{"data":[{"id":"m0","providerID":"test","limit":{"context":100}},{"id":"m1","providerID":"test","limit":{"context":200}}]}`)
		case "/api/model/default":
			fmt.Fprint(w, `{"data":{"providerID":"test","id":"m0"}}`)
		default:
			fmt.Fprint(w, `{"data":[]}`)
		}
	}))
	defer srv.Close()
	d := New("", nil)
	d.BaseURL = srv.URL
	defer d.CloseArchive()
	p, res, err := d.Open(t.Context(), protocol.OpenOptions{ID: "pub", NativeID: "ses_test"}, protocol.Sink{})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, _, err := d.Open(t.Context(), protocol.OpenOptions{ID: "alias", NativeID: "ses_test"}, protocol.Sink{}); !errors.Is(err, protocol.ErrSessionInUse) {
		t.Fatalf("duplicate session: %v", err)
	}
	if !(res.Model == "test/m0" && res.Effort == "v0" && res.WindowSize == 100 || res.Model == "test/m1" && res.Effort == "v1" && res.WindowSize == 200) {
		t.Fatalf("torn model snapshot: %+v", res)
	}
}
