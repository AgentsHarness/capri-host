package runtime

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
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

func TestRefreshActivatesOnceAndKeepsResidentSession(t *testing.T) {
	dir := t.TempDir()
	initial := &testDriver{kind: "original"}
	missing := &serviceDriver{testDriver: &testDriver{kind: "extra"}, unavailable: true}
	added := &serviceDriver{testDriver: &testDriver{kind: "extra"}, started: make(chan struct{})}
	manager := New(Config{Dir: dir, Preferred: "extra", Discover: func(id string) protocol.Driver {
		if id != "extra" {
			t.Errorf("unexpected rediscovery of %q", id)
		}
		return added
	}}, initial, missing)
	defer manager.Shutdown()
	manager.StartDrivers(t.Context())
	id := createForTest(t, manager, "", dir)
	var group sync.WaitGroup
	for range 8 {
		group.Go(func() {
			manager.Snapshot()
			manager.RefreshRuntimes()
			manager.Snapshot()
		})
	}
	group.Wait()
	select {
	case <-added.started:
	case <-time.After(2 * time.Second):
		t.Fatal("new driver was not started")
	}
	if got := createForTest(t, manager, "", dir); !strings.HasPrefix(got, "extra_") {
		t.Fatal(got)
	}
	sendForTest(t, manager, id, "turn")
	if initial.get(id).calls != 1 || added.calls.Load() != 1 {
		t.Fatal("refresh disturbed a resident session or duplicated the worker")
	}
	manager.Shutdown()
	if !added.stopped.Load() {
		t.Fatal("worker outlived manager")
	}
}

func TestRuntimeSwitchPreservesSessionsAndBlocksDispatch(t *testing.T) {
	dir := t.TempDir()
	driver := &testDriver{kind: "pi"}
	m := newTestManager(dir, driver, &testDriver{kind: "example"})
	defer m.Shutdown()
	id := createForTest(t, m, "pi", dir)
	if m.RuntimeBusy("pi") {
		t.Fatal("idle peer reported as busy")
	}
	m.ConfigureRuntimes("pi", nil, map[string]bool{"pi": false})
	m.RefreshRuntimes()
	status := m.Snapshot()
	if status.DefaultRuntimeID != "example" || len(status.Roster) != 0 || m.HasSession(id) || !m.RuntimeInstalled()["pi"] {
		t.Fatal(status)
	}
	if rows, _, _, err := m.ListSessions(t.Context()); err != nil || len(rows) != 0 {
		t.Fatalf("disabled session listed: %v, %v", rows, err)
	}
	if _, err := m.CreateSession(t.Context(), capri.SessionConfig{RuntimeID: "pi", Cwd: dir}); err == nil {
		t.Fatal("disabled agent accepted a session")
	}
	m.ConfigureRuntimes("pi", nil, map[string]bool{"pi": true})
	if m.Snapshot().DefaultRuntimeID != "pi" || !m.HasSession(id) {
		t.Fatal("did not restore preferred runtime and session")
	}
	sendForTest(t, m, id, "turn")
	if !m.RuntimeBusy("pi") || m.RuntimeBusy("example") {
		t.Fatal("active turn must only block its own runtime")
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
