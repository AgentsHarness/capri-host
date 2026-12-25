package runtime

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/opencode"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Exercise the native HTTP/SSE adapter through the same queue and mode paths as the server.
func openCodeManager(t *testing.T, events <-chan string, routes *http.ServeMux) (*Manager, string) {
	t.Helper()
	dir := t.TempDir()
	routes.HandleFunc("GET /api/event", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, ": connected\n\n")
		w.(http.Flusher).Flush()
		for {
			select {
			case <-r.Context().Done():
				return
			case event := <-events:
				if event == "" {
					return
				}
				fmt.Fprint(w, "data: ", event, "\n\n")
				w.(http.Flusher).Flush()
			}
		}
	})
	routes.HandleFunc("POST /api/session", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"data":{"id":"ses_test","agent":"build","location":{"directory":%q}}}`, dir)
	})
	routes.HandleFunc("GET /api/agent", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"data":[{"id":"build","mode":"primary"},{"id":"plan","mode":"primary"}]}`)
	})
	routes.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{"data":[]}`) })
	srv := httptest.NewServer(routes)
	t.Cleanup(srv.Close)
	driver := opencode.New("", nil)
	driver.BaseURL = srv.URL
	manager := newTestManager(dir, driver)
	t.Cleanup(manager.Shutdown)
	return manager, createForTest(t, manager, opencode.RuntimeID, dir)
}

func TestOpenCodeCombinedModeFailure(t *testing.T) {
	routes := http.NewServeMux()
	var writes atomic.Int32
	routes.HandleFunc("POST /api/session/ses_test/agent", func(w http.ResponseWriter, r *http.Request) {
		writes.Add(1)
		var body struct{ Agent string }
		json.NewDecoder(r.Body).Decode(&body)
		if body.Agent == "build" {
			http.Error(w, "rollback rejected", 500)
			return
		}
		w.WriteHeader(204)
	})
	routes.HandleFunc("PATCH /api/session/ses_test", func(w http.ResponseWriter, r *http.Request) {
		writes.Add(1)
		http.Error(w, "permission write failed", 500)
	})
	routes.HandleFunc("GET /api/session/ses_test", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"data":{"id":"ses_test","agent":"plan","permissions":[{"action":"shell","effect":"ask","resource":"*"}]}}`)
	})
	m, id := openCodeManager(t, nil, routes)
	req := capri.RuntimeModesRequest{RuntimeID: opencode.RuntimeID, SessionID: id}
	patch := capri.ModePatch{AgentPreset: "removed", Permission: "full-access"}
	if _, err := m.RuntimeModes(t.Context(), req, &patch); !errors.Is(err, protocol.ErrInvalid) || writes.Load() != 0 {
		t.Fatalf("invalid preset wrote native controls: writes=%d err=%v", writes.Load(), err)
	}
	patch.AgentPreset = "plan"
	if _, err := m.RuntimeModes(t.Context(), req, &patch); err == nil {
		t.Fatal("permission failure was hidden")
	}
	state := m.SessionStateOf(id).RuntimeMode
	if state == nil || state.Permission != "custom" || state.AgentPreset != "plan" {
		t.Fatalf("Host missed partially applied native mode: %+v", state)
	}
}

func TestOpenCodePartialClearRetainsFailedSteer(t *testing.T) {
	routes := http.NewServeMux()
	routes.HandleFunc("POST /api/session/ses_test/prompt", func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Text string }
		json.NewDecoder(r.Body).Decode(&body)
		fmt.Fprintf(w, `{"data":{"id":%q}}`, body.Text)
	})
	routes.HandleFunc("GET /api/session/ses_test/inbox", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"data":[{"id":"first","delivery":"steer"},{"id":"second","delivery":"steer"},{"id":"other","delivery":"steer"}]}`)
	})
	var retries atomic.Int32
	routes.HandleFunc("DELETE /api/session/ses_test/inbox/{id}", func(w http.ResponseWriter, r *http.Request) {
		switch r.PathValue("id") {
		case "first":
			if retries.Add(1) == 1 {
				http.Error(w, "failed", 500)
				return
			}
		case "second":
		default:
			t.Error("deleted external inbox entry")
		}
		w.WriteHeader(204)
	})
	m, id := openCodeManager(t, nil, routes)
	sendForTest(t, m, id, "active")
	for _, name := range []string{"first", "second"} {
		_, _, err := m.PromptWithOpts(t.Context(), id, []capri.ContentBlock{{"type": "text", "text": name}}, capri.PromptOpts{Meta: map[string]any{"promptId": name, "streamingBehavior": "steer"}})
		if err != nil {
			t.Fatal(err)
		}
	}
	clear := func() error { return m.ControlQueue(t.Context(), id, protocol.QueueCommand{Action: "clear"}) }
	if err := clear(); err == nil {
		t.Fatal("DELETE 500 was reported as a successful clear")
	}
	status := m.QueueStatus(id)
	rows := status["entries"].([]any)
	settled, _ := status["settledPromptIds"].([]string)
	if len(rows) != 1 || rows[0].(map[string]any)["id"] != "first" || !slices.Equal(settled, []string{"second"}) {
		t.Fatalf("unexpected state after partial clear: %v", status)
	}
	if err := clear(); err != nil || retries.Load() != 2 || len(m.QueueStatus(id)["entries"].([]any)) != 0 {
		t.Fatalf("failed to retry remaining row: %v %v", err, m.QueueStatus(id))
	}
}

func TestOpenCodeReconnectReleasesQueue(t *testing.T) {
	events := make(chan string, 1)
	prompts := make(chan string, 4)
	routes := http.NewServeMux()
	routes.HandleFunc("POST /api/session/ses_test/prompt", func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Text string }
		json.NewDecoder(r.Body).Decode(&body)
		prompts <- body.Text
		fmt.Fprintf(w, `{"data":{"id":%q}}`, body.Text)
	})
	routes.HandleFunc("GET /api/session/active", func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{"data":{}}`) })
	routes.HandleFunc("GET /api/session/ses_test", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"data":{"id":"ses_test","outcome":"succeeded","time":{"busy":100,"idle":200}}}`)
	})
	m, id := openCodeManager(t, events, routes)
	sendForTest(t, m, id, "first")
	if got := <-prompts; got != "first" {
		t.Fatal(got)
	}
	sendForTest(t, m, id, "later")
	events <- "" // The execution ended while the stream was offline.
	select {
	case got := <-prompts:
		if got != "later" {
			t.Fatal(got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("lost terminal stalled the queue", m.QueueStatus(id))
	}
	events <- `{"type":"session.execution.succeeded","data":{"sessionID":"ses_test"}}`
	waitQueueIdle(t, m, id)
	if state := m.SessionStateOf(id); state.LastTurnFailed || state.LastPromptID != "later" {
		t.Fatal(state)
	}
}
