package runtime

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type serviceDriver struct {
	*testDriver
	unavailable bool
	started     chan struct{}
	calls       atomic.Int32
	stopped     atomic.Bool
}

func (d *serviceDriver) Info() capri.RuntimeInfo {
	info := d.testDriver.Info()
	info.Available = !d.unavailable
	return info
}

func (d *serviceDriver) RunBackground(ctx context.Context) {
	if d.calls.Add(1) == 1 {
		close(d.started)
	}
	<-ctx.Done()
	d.stopped.Store(true)
}

func TestDriverServicesFollowManagerLifetime(t *testing.T) {
	active := &serviceDriver{testDriver: &testDriver{kind: "service"}, started: make(chan struct{})}
	missing := &serviceDriver{testDriver: &testDriver{kind: "absent"}, started: make(chan struct{}), unavailable: true}
	m := New(Config{Dir: t.TempDir()}, missing, active, &testDriver{kind: "basic"})
	defer m.Shutdown()
	if m.Snapshot().DefaultRuntimeID != "basic" || active.calls.Load() != 0 {
		t.Fatal("inspecting the catalog must not start drivers or select unavailable entries")
	}
	m.StartDrivers(t.Context())
	m.StartDrivers(t.Context())
	select {
	case <-active.started:
	case <-time.After(2 * time.Second):
		t.Fatal("non-default driver was not started")
	}
	m.Shutdown()
	m.StartDrivers(t.Context())
	if active.calls.Load() != 1 || !active.stopped.Load() || missing.calls.Load() != 0 {
		t.Fatalf("active %d, stopped %v, unavailable %d", active.calls.Load(), active.stopped.Load(), missing.calls.Load())
	}
}

func TestAutomaticSelectionFollowsCatalogOrder(t *testing.T) {
	for _, tc := range []struct {
		first, second, preferred, want string
	}{
		{"zulu", "alpha", "", "alpha"},
		{"alpha", "zulu", "absent", "alpha"},
		{"zulu", "alpha", "zulu", "zulu"},
		{"alpha", "zulu", "zulu", "zulu"},
	} {
		dir := t.TempDir()
		m := New(Config{Dir: dir, Preferred: tc.preferred}, &testDriver{kind: tc.first}, &testDriver{kind: tc.second})
		id := createForTest(t, m, "", dir)
		if m.Snapshot().DefaultRuntimeID != tc.want || !strings.HasPrefix(id, tc.want+"_") {
			t.Fatalf("selection %+v created %q", tc, id)
		}
		m.Shutdown()
	}
}

func TestMinimalDriverProjectsLiteHistory(t *testing.T) {
	dir := t.TempDir()
	m := New(Config{Dir: dir}, &testDriver{kind: "example"})
	defer m.Shutdown()
	id := createForTest(t, m, "example", dir)
	session := m.sessions[id]
	body := strings.Repeat("detail", 500)
	session.appendUpdate(map[string]any{"sessionUpdate": "tool_call", "toolCallId": "tool", "rawOutput": body}, 1)
	lite, err := m.SessionUpdates(t.Context(), id, dir, capri.SessionUpdatesOpts{Detail: capri.DetailLite})
	if err != nil || lite.Projected != capri.DetailLite || lite.OmittedBytes == 0 || len(lite.Updates) != 1 {
		t.Fatalf("lite %#v, error %v", lite, err)
	}
	full, err := m.SessionUpdates(t.Context(), id, dir)
	if err != nil || full.Projected != "" || full.TotalCount != lite.TotalCount || len(full.Updates) != 1 {
		t.Fatalf("full %#v, error %v", full, err)
	}
	update := func(page capri.UpdatesPage) map[string]any {
		return page.Updates[0].(map[string]any)["params"].(map[string]any)["update"].(map[string]any)
	}
	if update(lite)["rawOutput"] != nil || update(full)["rawOutput"] != body {
		t.Fatal("lite and full history must be isolated")
	}
}
