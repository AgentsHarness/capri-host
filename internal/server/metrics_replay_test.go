package server

import (
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/config"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Each byte stands for one persisted call. Count actual reads of the fixture,
// and count the live adapter separately from HTTP dispatch.
type meteredDriver struct {
	minimalDriver
	scans, rpc int
	peers      []*meteredPeer
}
type meteredPeer struct {
	compactPeer
	driver *meteredDriver
	sink   protocol.Sink
	file   string
}

func (d *meteredDriver) Info() capri.RuntimeInfo {
	info := d.minimalDriver.Info()
	info.Capabilities[capri.Compact] = true
	return info
}
func (d *meteredDriver) Open(ctx context.Context, opts protocol.OpenOptions, sink protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	peer, result, err := d.minimalDriver.Open(ctx, opts, sink)
	result.File = filepath.Join(opts.Cwd, opts.ID+".calls")
	p := &meteredPeer{compactPeer{peer}, d, sink, result.File}
	d.peers = append(d.peers, p)
	return p, result, err
}
func (p *meteredPeer) Start(context.Context, protocol.Prompt) error { return nil }
func (p *meteredPeer) RefreshStats(context.Context, *protocol.Metrics) error {
	p.driver.rpc++
	return nil
}
func (d *meteredDriver) Statistics(_ context.Context, source protocol.HistorySource, from, to int64) (protocol.Metrics, error) {
	d.scans++
	data, err := os.ReadFile(source.File)
	m := protocol.NewMetrics(from, to)
	for i := range data {
		m.Add("m", replayCall(), 1609459200, i == 0)
	}
	m.SetTotals(m.Report.Total)
	return m, err
}
func replayCall() protocol.UsageDelta {
	return protocol.UsageDelta{Tokens: capri.Tokens{InputTokens: 10, OutputTokens: 2, TotalTokens: 12, ModelCalls: 1}}
}

func TestMetricsReplay(t *testing.T) {
	for _, legacy := range []bool{true, false} {
		t.Run(fmt.Sprintf("baseline=%t", legacy), func(t *testing.T) { replayMetrics(t, legacy) })
	}
}

func replayMetrics(t *testing.T, legacy bool) {
	dir := t.TempDir()
	d := &meteredDriver{}
	host := runtime.New(runtime.Config{Dir: dir, HostID: "h"}, d)
	defer host.Shutdown()
	s := New(config.Config{}, host)
	a := createActiveSessionIn(t, s, dir, "example")
	b := createActiveSessionIn(t, s, dir, "example")
	write := func(p *meteredPeer, calls int) {
		t.Helper()
		if err := os.WriteFile(p.file, make([]byte, calls), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range d.peers {
		write(p, 0)
	}
	s.counts = nil
	sid := a
	post := func(path string) map[string]any {
		t.Helper()
		rec := postJSON(t, s, "/api/"+path, fmt.Sprintf(`{"sessionId":%q,"cwd":%q}`, sid, dir))
		body := decodeBody(t, rec)
		if rec.Code != 200 || body["ok"] != true {
			t.Fatal(path, rec.Code, body)
		}
		return body
	}
	stats := func() map[string]any { return post("session-stats")["stats"].(map[string]any) }
	if initial := stats(); initial["usageSeq"] != 0.0 {
		t.Fatal(initial)
	}
	events, unsub := host.Subscribe()
	defer unsub()
	_, _, err := host.PromptWithOpts(t.Context(), a, []capri.ContentBlock{{"type": "text", "text": "sample"}}, capri.PromptOpts{})
	if err != nil {
		t.Fatal(err)
	}
	next := 3000
	for i := 1; i <= 15; i++ {
		if legacy && next < i*4000 {
			if during := stats(); during["usageSeq"] != nil {
				t.Fatal(during)
			}
			next += 5100
		}
		write(d.peers[0], i)
		u := replayCall()
		d.peers[0].sink.Emit(protocol.Event{Type: protocol.Usage, Usage: &u, Model: "m"})
	}
	d.peers[0].sink.Emit(protocol.Event{Type: protocol.Done})
	waitEvent(t, events, func(ev capri.Event) bool { return ev["type"] == "done" && ev["sessionId"] == a })
	if got := stats(); got["totalTokens"] != 180.0 || got["usageSeq"] != 15.0 {
		t.Fatal(got)
	}
	if _, err := host.CompactSession(t.Context(), a, ""); err != nil {
		t.Fatal(err)
	}
	waitEvent(t, events, func(ev capri.Event) bool { return ev["type"] == "auto_compact_completed" && ev["sessionId"] == a })
	stats()
	sid = b
	stats()
	roster, panels := 2, 1
	if legacy {
		stats()
		roster, panels = 4, 3
	}
	stats()
	for range roster {
		post("sessions")
	}
	for range panels {
		rec := postJSON(t, s, capri.ReportPath, `{}`)
		if body := decodeBody(t, rec); rec.Code != 200 || body["ok"] != true || body["result"].(map[string]any)["total"].(map[string]any)["totalTokens"] != 180.0 {
			t.Fatal(body)
		}
		post("session/usage")
		if !legacy {
			continue
		}
		post("session-info")
		post("session/info")
		rec = postJSON(t, s, capri.GrokBillingPath, `{}`)
		if rec.Code != 422 || decodeBody(t, rec)["ok"] != false {
			t.Fatal(rec.Body)
		}
		rec = httptest.NewRecorder()
		s.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "http://127.0.0.1/api/status", nil))
		if rec.Code != 200 || decodeBody(t, rec)["hostId"] != "h" {
			t.Fatal(rec.Body)
		}
	}
	var executed uint64
	for _, counts := range s.counts {
		executed += counts.direct + counts.relay
	}
	if legacy && (executed != 40 || d.rpc != 24 || d.scans != 20) || !legacy && (executed != 9 || d.rpc != 6 || d.scans != 5) {
		t.Errorf("reads=%d live=%d scans=%d", executed, d.rpc, d.scans)
	}
	for route, counts := range s.counts {
		t.Logf("%s status=%d executed=%d", route.pattern, route.status, counts.direct+counts.relay)
	}
	t.Logf("handlers=%d live=%d scans=%d", executed, d.rpc, d.scans)
}
