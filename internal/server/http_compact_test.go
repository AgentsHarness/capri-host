package server

import (
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/acp"
	"github.com/AgentsHarness/capri-host/internal/adapters/grok"
	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/eventbus"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// A third runtime adds only Compact to the minimal peer. No native events.
type compactDriver struct{ minimalDriver }
type compactPeer struct{ protocol.Peer }

func (compactDriver) Info() capri.RuntimeInfo {
	return capri.RuntimeInfo{ID: "third", Available: true, Capabilities: map[string]bool{capri.Compact: true}}
}
func (d compactDriver) Open(ctx context.Context, opts protocol.OpenOptions, sink protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	peer, result, err := d.minimalDriver.Open(ctx, opts, sink)
	return compactPeer{peer}, result, err
}
func (p compactPeer) Compact(ctx context.Context, instructions string) (map[string]any, error) {
	switch instructions {
	case "fail":
		return nil, errors.New("upstream failure")
	case "exit":
		p.Peer.Close()
		fallthrough
	case "hold":
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Second):
			return nil, errors.New("missing cancellation")
		}
	}
	return map[string]any{"summary": instructions}, nil
}

func TestCompactAcrossBackends(t *testing.T) {
	t.Setenv(ACPHostFakeAgentEnv, "1")
	dir := t.TempDir()
	bus := eventbus.NewEventBus()
	native := &grok.Driver{Bridge: acp.NewBridgeOn(acp.GrokConfig{Bin: os.Args[0], GrokHome: dir, LastSessionFile: filepath.Join(dir, "last.json")}, bus)}
	host := runtime.New(runtime.Config{Dir: dir, Bus: bus, Preferred: "third"}, native, compactDriver{}, minimalDriver{})
	defer host.Shutdown()
	s := New(config.Config{}, host)
	id := createActiveSessionIn(t, s, dir, "grok")
	other := createActiveSessionIn(t, s, dir, "third")
	for _, info := range host.Snapshot().Runtimes {
		cap, declared := info.Capabilities[capri.Compact]
		if !declared || cap != (info.ID != "example") || info.CapabilityVersion != capri.CapabilityVersion {
			t.Fatal(info)
		}
	}
	if rec := postJSON(t, s, capri.CompactPath, `{"sessionId":"opaque-unknown"}`); rec.Code != 404 {
		t.Fatal(rec.Body)
	}
	for _, tc := range []struct{ path, body, session, field, note string }{
		{capri.CompactPath, `{"sessionId":"` + id + `","customInstructions":"retain <names>"}`, id, "userContext", "retain <names>"},
		{capri.CompactPath, `{"sessionId":"` + id + `"}`, id, "userContext", ""},
		{capri.CompactPath, `{"sessionId":"` + other + `","customInstructions":"keep this"}`, other, "summary", "keep this"},
	} {
		events, unsub := host.Subscribe()
		for attempt, scope := range []string{"direct", "root", "direct"} {
			rec := httptest.NewRecorder()
			req := idemRequest("POST", "http://127.0.0.1"+tc.path, tc.body, "compact-"+tc.note, scope)
			s.Handler().ServeHTTP(rec, req)
			if rec.Code != 200 || (attempt > 0 && rec.Header().Get(idemHeaderReplay) == "") {
				t.Fatal(rec.Code, rec.Body)
			}
			res := decodeBody(t, rec)["result"].(map[string]any)
			if tc.note == "" && res[tc.field] != nil || tc.note != "" && res[tc.field] != tc.note {
				t.Fatal(res)
			}
		}
		var seen []string
		for len(events) > 0 {
			ev := <-events
			kind := ev["type"].(string)
			if strings.HasPrefix(kind, "auto_compact_") || kind == "usage" {
				if ev["sessionId"] != tc.session || kind != "usage" && ev["update"].(map[string]any)["reason"] != "manual" {
					t.Fatal(ev)
				}
				seen = append(seen, kind)
			}
		}
		unsub()
		if strings.Join(seen, ",") != "auto_compact_started,usage,auto_compact_completed" || host.SessionStateOf(tc.session).Busy {
			t.Fatal(seen, tc)
		}
	}
	if window := host.SessionStateOf(id).Context; window == nil || window.Used == nil || *window.Used != 42 {
		t.Fatal(window)
	}
}

func TestCompactConflictAndCancellation(t *testing.T) {
	dir := t.TempDir()
	host := runtime.New(runtime.Config{Dir: dir}, compactDriver{})
	defer host.Shutdown()
	s := New(config.Config{}, host)
	id := createActiveSessionIn(t, s, dir, "third")
	body := `{"sessionId":"` + id + `"}`
	ch, unsubscribe := host.Subscribe()
	defer unsubscribe()
	result := make(chan int, 1)
	go func() {
		result <- postJSON(t, s, capri.CompactPath, `{"sessionId":"`+id+`","customInstructions":"hold"}`).Code
	}()
	waitEvent(t, ch, func(ev capri.Event) bool { return ev["type"] == "auto_compact_started" })
	if state := host.SessionStateOf(id); !state.Busy || !state.Compacting {
		t.Fatal(state)
	}
	for _, tc := range []struct{ path, payload string }{
		{capri.CompactPath, body},
		{"/api/session-close", body},
		{capri.ChangeArchivePath, `{"runtimeId":"third","sessionId":"` + id + `","cwd":"` + dir + `","action":"deleteDirect"}`},
	} {
		if rec := postJSON(t, s, tc.path, tc.payload); rec.Code != 409 {
			t.Fatalf("%s %d %s", tc.path, rec.Code, rec.Body)
		}
	}
	if rec := postJSON(t, s, capri.CancelPath, body); rec.Code != 200 {
		t.Fatal(rec.Body)
	}
	if code := <-result; code != 409 {
		t.Fatal(code)
	}
	waitEvent(t, ch, func(ev capri.Event) bool { return ev["type"] == "auto_compact_cancelled" })
	for _, instruction := range []string{"fail", "exit"} {
		rec := postJSON(t, s, capri.CompactPath, `{"sessionId":"`+id+`","customInstructions":"`+instruction+`"}`)
		if rec.Code != 502 || host.SessionStateOf(id).Busy {
			t.Fatal(rec.Code, rec.Body)
		}
		waitEvent(t, ch, func(ev capri.Event) bool { return ev["type"] == "auto_compact_failed" })
	}
	if rec := postJSON(t, s, capri.CompactPath, body); rec.Code != 200 || host.SessionStateOf(id).Busy {
		t.Fatal(rec.Body)
	}
}
