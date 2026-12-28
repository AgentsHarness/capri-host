package runtime

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type censusDriver struct {
	testDriver
	mu      sync.Mutex
	history bool
	killOK  bool
	rows    protocol.ActivityRows[capri.ActivityTask]
	err     error
	onRead  func()
	calls   int
}

func (d *censusDriver) Info() capri.RuntimeInfo {
	info := d.testDriver.Info()
	info.Available = true
	info.Capabilities[capri.TaskList] = true
	info.Capabilities[capri.TaskKill] = d.killOK
	return info
}

func (d *censusDriver) ReportsHistoricalTasks() bool { return d.history }

func (d *censusDriver) ActivityTasks(context.Context, protocol.HistorySource) (protocol.ActivityRows[capri.ActivityTask], error) {
	d.mu.Lock()
	rows, err, onRead := d.rows, d.err, d.onRead
	d.calls++
	d.mu.Unlock()
	if onRead != nil {
		onRead()
	}
	rows.Items = append([]capri.ActivityTask(nil), rows.Items...)
	return rows, err
}

func (d *censusDriver) KillActivityTask(_ context.Context, _ protocol.HistorySource, taskID, _ string) (capri.TaskKillResult, error) {
	if !d.killOK {
		return capri.TaskKillResult{}, protocol.ErrUnsupported
	}
	return capri.TaskKillResult{TaskID: taskID, Outcome: capri.TaskKilled}, nil
}

func newCensusSession(t *testing.T, m *Manager, d protocol.Driver, id string) *session {
	t.Helper()
	if err := os.MkdirAll(m.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	current := m.newSession(Record{ID: id, Runtime: d.Info().ID, Cwd: t.TempDir(), NativeID: "native-" + id, Created: 1, Updated: 1})
	current.peer = &testPeer{done: make(chan struct{})}
	m.mu.Lock()
	m.sessions[id] = current
	m.mu.Unlock()
	return current
}

func censusInt(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case float64:
		return int(n), true
	}
	return 0, false
}

func censusPatchRows(ev capri.Event) []map[string]any {
	if ev["type"] != "sessions_changed" {
		return nil
	}
	params, _ := ev["params"].(map[string]any)
	list, _ := params["upserted"].([]any)
	var out []map[string]any
	for _, item := range list {
		row, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if _, has := row["bgRunning"]; has {
			out = append(out, row)
		}
	}
	return out
}

func nextCensusPatch(t *testing.T, ch <-chan capri.Event, wantSession string) map[string]any {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case ev := <-ch:
			for _, row := range censusPatchRows(ev) {
				if row["sessionId"] != wantSession {
					continue
				}
				params, _ := ev["params"].(map[string]any)
				if ev["sessionId"] != nil || params["sessionId"] != nil {
					t.Fatalf("census patch must not carry top-level sessionId: %+v", ev)
				}
				return row
			}
		case <-deadline:
			t.Fatalf("timed out waiting for census patch for %s", wantSession)
		}
	}
}

func assertNoCensusPatch(t *testing.T, ch <-chan capri.Event, wantSession string) {
	t.Helper()
	time.Sleep(20 * time.Millisecond)
	for {
		select {
		case ev := <-ch:
			for _, row := range censusPatchRows(ev) {
				if row["sessionId"] == wantSession {
					t.Fatalf("unexpected census patch: %+v", row)
				}
			}
		default:
			return
		}
	}
}

func listCensusRow(t *testing.T, m *Manager, id string) map[string]any {
	t.Helper()
	rows, _, _, err := m.ListSessions(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range rows {
		row, ok := raw.(map[string]any)
		if ok && row["sessionId"] == id {
			return row
		}
	}
	t.Fatalf("session %s missing from ListSessions: %+v", id, rows)
	return nil
}

func emitCensus(current *session, typ protocol.Kind, id string) {
	current.mu.Lock()
	defer current.mu.Unlock()
	current.activityEvent(protocol.Event{Type: typ, Task: &capri.ActivityTask{TaskID: id, Running: typ == protocol.TaskBackgrounded}})
}

func TestCensusEventLifecycleAndRosterPatches(t *testing.T) {
	driver := &censusDriver{testDriver: testDriver{kind: "censusrt"}}
	m := newTestManager(t.TempDir(), driver)
	defer m.Shutdown()
	sub, unsub := m.Subscribe()
	defer unsub()

	current := newCensusSession(t, m, driver, "census_sess_1")
	id := current.record.ID

	// Events attributed to another session must be ignored.
	current.mu.Lock()
	current.activityEvent(protocol.Event{Type: protocol.TaskBackgrounded, Task: &capri.ActivityTask{TaskID: "x", SessionID: "other"}})
	current.mu.Unlock()
	assertNoCensusPatch(t, sub, id)

	emitCensus(current, protocol.TaskCompleted, "unknown")
	assertNoCensusPatch(t, sub, id)
	emitCensus(current, protocol.TaskBackgrounded, "t1")
	first := nextCensusPatch(t, sub, id)
	if got, _ := censusInt(first["bgRunning"]); got != 1 || first["hasTasks"] != true {
		t.Fatalf("first patch = %+v", first)
	}
	if _, ok := first["bgCount"]; ok {
		t.Fatalf("bgCount must be omitted for live-only drivers: %+v", first)
	}

	// Duplicate backgrounded and repeated completed are idempotent and never negative.
	emitCensus(current, protocol.TaskBackgrounded, "t1")
	assertNoCensusPatch(t, sub, id)
	emitCensus(current, protocol.TaskBackgrounded, "t2")
	if got, _ := censusInt(nextCensusPatch(t, sub, id)["bgRunning"]); got != 2 {
		t.Fatal("want 2 running after second task")
	}

	// Turn finishes while background tasks keep running: status is not busy, BG stays.
	current.mu.Lock()
	current.active = &protocol.Prompt{ID: "p1"}
	current.started = time.Now().UnixMilli()
	current.finish(protocol.Event{Type: protocol.Done})
	current.mu.Unlock()
	row := listCensusRow(t, m, id)
	if got, _ := censusInt(row["bgRunning"]); got != 2 {
		t.Fatalf("turn end must keep running bg tasks, row=%+v", row)
	}
	status := row["status"].(map[string]any)
	if status["busy"] == true {
		t.Fatalf("session with only background tasks should not report turn busy: %+v", status)
	}
	assertNoCensusPatch(t, sub, id)

	emitCensus(current, protocol.TaskCompleted, "t1")
	emitCensus(current, protocol.TaskCompleted, "t1")
	if got, _ := censusInt(nextCensusPatch(t, sub, id)["bgRunning"]); got != 1 {
		t.Fatal("completing one of two parallel tasks must leave bgRunning=1")
	}
	assertNoCensusPatch(t, sub, id)

	emitCensus(current, protocol.TaskCompleted, "t2")
	last := nextCensusPatch(t, sub, id)
	if got, ok := censusInt(last["bgRunning"]); !ok || got != 0 {
		t.Fatalf("last completion must explicitly send bgRunning=0, got %+v", last)
	}
	if last["hasTasks"] != true {
		t.Fatalf("hasTasks stays true once tasks were observed: %+v", last)
	}
	if got, _ := censusInt(listCensusRow(t, m, id)["bgRunning"]); got != 0 {
		t.Fatalf("ListSessions must report bgRunning=0, got %d", got)
	}
	emitCensus(current, protocol.TaskCompleted, "t2")
	assertNoCensusPatch(t, sub, id)
}

func TestCensusSnapshotCalibrationSemantics(t *testing.T) {
	t.Run("history driver complete snapshot sets count and absence", func(t *testing.T) {
		driver := &censusDriver{testDriver: testDriver{kind: "censusrt"}, history: true}
		m := newTestManager(t.TempDir(), driver)
		defer m.Shutdown()
		current := newCensusSession(t, m, driver, "census_sess_snap1")

		emitCensus(current, protocol.TaskBackgrounded, "old-missing")
		current.mu.Lock()
		token := current.beginCensusTokenLocked()
		current.mu.Unlock()
		current.applyCensusSnapshot(token, []capri.ActivityTask{
			{TaskID: "a", Running: true}, {TaskID: "b", Running: false},
		}, true)

		row := listCensusRow(t, m, current.record.ID)
		if got, _ := censusInt(row["bgRunning"]); got != 1 {
			t.Fatalf("complete snapshot must drop missing running tasks, got %+v", row)
		}
		if got, ok := censusInt(row["bgCount"]); !ok || got != 2 {
			t.Fatalf("complete snapshot on history driver must report bgCount=2, got %+v", row)
		}

		// Partial snapshot settles present rows, keeps unmentioned running rows, and does not invent bgCount.
		driver2 := &censusDriver{testDriver: testDriver{kind: "censusrt2"}}
		m2 := newTestManager(t.TempDir(), driver2)
		defer m2.Shutdown()
		partialSession := newCensusSession(t, m2, driver2, "census_sess_partial")
		emitCensus(partialSession, protocol.TaskBackgrounded, "keep-unmentioned")
		partialSession.mu.Lock()
		pt := partialSession.beginCensusTokenLocked()
		partialSession.mu.Unlock()
		partialSession.applyCensusSnapshot(pt, []capri.ActivityTask{
			{TaskID: "keep-unmentioned", Running: false}, {TaskID: "extra", Running: true}, {TaskID: "done-x", Running: false},
		}, false)
		prow := listCensusRow(t, m2, partialSession.record.ID)
		if got, _ := censusInt(prow["bgRunning"]); got != 1 || prow["hasTasks"] != true {
			t.Fatalf("partial bgRunning wrong: %+v", prow)
		}
		if _, ok := prow["bgCount"]; ok {
			t.Fatalf("partial snapshot must not establish bgCount: %+v", prow)
		}

		// Unmentioned running row survives a partial snapshot that omits it entirely.
		emitCensus(partialSession, protocol.TaskBackgrounded, "absent-from-partial")
		partialSession.mu.Lock()
		pt2 := partialSession.beginCensusTokenLocked()
		partialSession.mu.Unlock()
		partialSession.applyCensusSnapshot(pt2, []capri.ActivityTask{{TaskID: "extra", Running: true}}, false)
		partialSession.mu.Lock()
		_, kept := partialSession.census.running["absent-from-partial"]
		_, stillExtra := partialSession.census.running["extra"]
		partialSession.mu.Unlock()
		if !kept || !stillExtra {
			t.Fatalf("partial snapshot removed an unmentioned running task: kept=%v extra=%v", kept, stillExtra)
		}
	})

	t.Run("live-only driver omits bgCount even on complete snapshot", func(t *testing.T) {
		driver := &censusDriver{testDriver: testDriver{kind: "censusrt"}, history: false}
		m := newTestManager(t.TempDir(), driver)
		defer m.Shutdown()
		current := newCensusSession(t, m, driver, "census_sess_live")
		current.mu.Lock()
		token := current.beginCensusTokenLocked()
		current.mu.Unlock()
		current.applyCensusSnapshot(token, []capri.ActivityTask{
			{TaskID: "live1", Running: true}, {TaskID: "done1", Running: false},
		}, true)
		row := listCensusRow(t, m, current.record.ID)
		if got, _ := censusInt(row["bgRunning"]); got != 1 {
			t.Fatalf("bgRunning wrong: %+v", row)
		}
		if _, ok := row["bgCount"]; ok {
			t.Fatalf("live-only snapshot must omit bgCount: %+v", row)
		}
	})

	t.Run("dirty rows downgrade completeness and failure keeps state", func(t *testing.T) {
		driver := &censusDriver{testDriver: testDriver{kind: "censusrt"}, history: true}
		m := newTestManager(t.TempDir(), driver)
		defer m.Shutdown()
		current := newCensusSession(t, m, driver, "census_sess_dirty")
		emitCensus(current, protocol.TaskBackgrounded, "keep-me")
		driver.rows.Items = []capri.ActivityTask{{TaskID: "other-task", SessionID: "other-session", Running: true}}
		current.calibrateCensus()
		current.mu.Lock()
		_, kept := current.census.running["keep-me"]
		known := current.census.countKnown
		current.mu.Unlock()
		if !kept || known {
			t.Fatalf("misattributed rows must downgrade complete snapshot: kept=%v known=%v", kept, known)
		}

		// Establish known count then fail the next query: state must be preserved.
		current.mu.Lock()
		tok2 := current.beginCensusTokenLocked()
		current.mu.Unlock()
		current.applyCensusSnapshot(tok2, []capri.ActivityTask{
			{TaskID: "keep-me", Running: true}, {TaskID: "past", Running: false},
		}, true)

		for _, qerr := range []error{errors.New("provider unavailable"), context.DeadlineExceeded} {
			driver.mu.Lock()
			driver.err = qerr
			driver.rows = protocol.ActivityRows[capri.ActivityTask]{Items: []capri.ActivityTask{{TaskID: "keep-me", Running: false}}}
			driver.mu.Unlock()
			current.calibrateCensus()
		}
		row := listCensusRow(t, m, current.record.ID)
		if got, _ := censusInt(row["bgRunning"]); got != 1 {
			t.Fatalf("failed query must preserve last running state: %+v", row)
		}
		if got, ok := censusInt(row["bgCount"]); !ok || got != 2 {
			t.Fatalf("failed query must preserve last bgCount: %+v", row)
		}
	})
}

func TestCensusTokenGuards(t *testing.T) {
	driver := &censusDriver{testDriver: testDriver{kind: "censusrt"}, history: true}
	m := newTestManager(t.TempDir(), driver)
	defer m.Shutdown()
	current := newCensusSession(t, m, driver, "census_sess_guard")

	// Event during query invalidates snapshot even if snapshot says zero running.
	current.mu.Lock()
	token := current.beginCensusTokenLocked()
	current.mu.Unlock()
	emitCensus(current, protocol.TaskBackgrounded, "event-task")
	current.applyCensusSnapshot(token, nil, true)
	current.mu.Lock()
	_, present := current.census.running["event-task"]
	current.mu.Unlock()
	if !present {
		t.Fatal("stale snapshot overwrote a concurrent TaskBackgrounded event")
	}

	// Ticket order: older ticket finishing after newer one is ignored.
	current.mu.Lock()
	t1 := current.beginCensusTokenLocked()
	t2 := current.beginCensusTokenLocked()
	current.mu.Unlock()
	current.applyCensusSnapshot(t2, []capri.ActivityTask{{TaskID: "newer", Running: true}}, true)
	current.applyCensusSnapshot(t1, []capri.ActivityTask{{TaskID: "older", Running: true}}, true)
	current.mu.Lock()
	_, hasNewer := current.census.running["newer"]
	_, hasOlder := current.census.running["older"]
	current.mu.Unlock()
	if !hasNewer || hasOlder {
		t.Fatalf("out-of-order snapshot must be ignored: newer=%v older=%v", hasNewer, hasOlder)
	}

	// When the earlier request returns first, the newer result still wins.
	current.mu.Lock()
	first := current.beginCensusTokenLocked()
	last := current.beginCensusTokenLocked()
	current.mu.Unlock()
	current.applyCensusSnapshot(first, []capri.ActivityTask{{TaskID: "running", Running: true}}, true)
	current.applyCensusSnapshot(last, []capri.ActivityTask{{TaskID: "running", Running: false}}, true)
	if row := listCensusRow(t, m, current.record.ID); row["bgRunning"] != 0 {
		t.Fatalf("newer empty running set was lost: %v", row)
	}

	// Detach invalidates token and resets connection-owned running state while keeping history.
	current.mu.Lock()
	t3 := current.beginCensusTokenLocked()
	current.detachLocked("test detach")
	current.mu.Unlock()
	current.applyCensusSnapshot(t3, []capri.ActivityTask{{TaskID: "post-detach", Running: true}}, true)
	current.mu.Lock()
	_, added := current.census.running["post-detach"]
	liveCount := len(current.census.running)
	current.mu.Unlock()
	if added || liveCount != 0 {
		t.Fatalf("detached connection snapshot applied or running kept: added=%v count=%d", added, liveCount)
	}
	row := listCensusRow(t, m, current.record.ID)
	if got, _ := censusInt(row["bgRunning"]); got != 0 || row["hasTasks"] != true {
		t.Fatalf("after detach bgRunning should be 0 and hasTasks true: %+v", row)
	}

	// Closed session rejects snapshots.
	current.mu.Lock()
	closedGen := current.generation
	current.closed = true
	current.mu.Unlock()
	current.applyCensusSnapshot(censusToken{generation: closedGen, ticket: 999}, []capri.ActivityTask{{TaskID: "closed", Running: true}}, true)
	current.mu.Lock()
	_, closedAdded := current.census.running["closed"]
	current.mu.Unlock()
	if closedAdded {
		t.Fatal("closed session accepted snapshot")
	}
}

// TestCodexStyleSelfEmitDuringQuery covers codexTasks emitting TaskBackgrounded /
// TaskCompleted synchronously inside ActivityTasks before returning its rows:
// the revision guard skips the now-stale snapshot while the emitted events
// themselves already produced the exact running set.
func TestCodexStyleSelfEmitDuringQuery(t *testing.T) {
	driver := &censusDriver{testDriver: testDriver{kind: "censusrt"}, history: false}
	m := newTestManager(t.TempDir(), driver)
	defer m.Shutdown()
	current := newCensusSession(t, m, driver, "census_sess_selfemit")

	driver.rows = protocol.ActivityRows[capri.ActivityTask]{Items: []capri.ActivityTask{
		{TaskID: "term-1", Running: true}, {TaskID: "term-old", Running: false},
	}}
	driver.onRead = func() {
		current.mu.Lock()
		current.censusEventLocked(protocol.Event{Type: protocol.TaskBackgrounded, Task: &capri.ActivityTask{TaskID: "term-1", Running: true}})
		current.censusEventLocked(protocol.Event{Type: protocol.TaskCompleted, Task: &capri.ActivityTask{TaskID: "term-old", Running: false}})
		current.mu.Unlock()
	}
	current.calibrateCensus()

	current.mu.Lock()
	_, running := current.census.running["term-1"]
	_, oldRunning := current.census.running["term-old"]
	current.mu.Unlock()
	if !running || oldRunning {
		t.Fatalf("self-emitted events must determine final running state: running=%v old=%v", running, oldRunning)
	}
	row := listCensusRow(t, m, current.record.ID)
	if _, ok := row["bgCount"]; ok {
		t.Fatalf("codex-like driver must omit bgCount: %+v", row)
	}
}

func TestCensusOpenCalibrationSessionActivityAndKill(t *testing.T) {
	driver := &censusDriver{
		testDriver: testDriver{kind: "censusrt"},
		history:    true,
		killOK:     true,
		rows: protocol.ActivityRows[capri.ActivityTask]{Items: []capri.ActivityTask{
			{TaskID: "restored-bg", Running: true}, {TaskID: "restored-done", Running: false},
		}},
	}
	m := newTestManager(t.TempDir(), driver)
	defer m.Shutdown()
	dir := t.TempDir()
	id := createForTest(t, m, "censusrt", dir)
	// Brand-new native sessions have no pre-existing tasks and skip open probes.
	driver.mu.Lock()
	initialCalls := driver.calls
	driver.mu.Unlock()
	if initialCalls != 0 {
		t.Fatalf("brand-new session must not probe ActivityTasks on create, calls=%d", initialCalls)
	}

	// Detach then re-attach (resume): calibration must fill restored tasks
	// even though resume emitted no TaskBackgrounded events.
	current := m.mustSession(t, id)
	current.stop()
	owner, err := m.owner(id, false)
	if err != nil {
		t.Fatal(err)
	}
	_, release, err := owner.acquireWith(t.Context(), openIntent{})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	waitCensus := func(wantRunning, wantCount int) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for {
			row := listCensusRow(t, m, id)
			r, _ := censusInt(row["bgRunning"])
			c, hasC := censusInt(row["bgCount"])
			if r == wantRunning && hasC && c == wantCount {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("census did not reach bgRunning=%d bgCount=%d: %+v", wantRunning, wantCount, row)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	waitCensus(1, 2)

	// Subsequent SessionActivity success recalibrates too.
	driver.mu.Lock()
	driver.rows = protocol.ActivityRows[capri.ActivityTask]{Items: []capri.ActivityTask{{TaskID: "restored-bg", Running: false}}}
	driver.mu.Unlock()
	if _, err := m.SessionActivity(t.Context(), capri.ActivityRequest{Target: capri.Target{SessionID: id, Cwd: dir}}); err != nil {
		t.Fatal(err)
	}
	waitCensus(0, 1)

	// TaskKill success schedules a background calibration.
	driver.mu.Lock()
	driver.rows = protocol.ActivityRows[capri.ActivityTask]{Items: []capri.ActivityTask{{TaskID: "kill-bg", Running: true}}}
	driver.mu.Unlock()
	current.calibrateCensus()
	waitCensus(1, 1)
	driver.mu.Lock()
	driver.rows = protocol.ActivityRows[capri.ActivityTask]{Items: []capri.ActivityTask{{TaskID: "kill-bg", Running: false}}}
	driver.mu.Unlock()
	if _, err := m.ActivityAction(t.Context(), capri.ActivityRequest{Target: capri.Target{SessionID: id, Cwd: dir}, TaskID: "kill-bg"}, capri.TaskKill); err != nil {
		t.Fatal(err)
	}
	waitCensus(0, 1)
}

func (m *Manager) mustSession(t *testing.T, id string) *session {
	t.Helper()
	current, ok := m.lookup(id)
	if !ok {
		t.Fatalf("missing session %s", id)
	}
	return current
}

func TestCensusDisabledWithoutNativeTaskCapability(t *testing.T) {
	driver := &testDriver{kind: "pitest"}
	m := newTestManager(t.TempDir(), driver)
	defer m.Shutdown()
	sub, unsub := m.Subscribe()
	defer unsub()
	current := newCensusSession(t, m, driver, "census_sess_pi")

	emitCensus(current, protocol.TaskBackgrounded, "t1")
	assertNoCensusPatch(t, sub, current.record.ID)
	row := listCensusRow(t, m, current.record.ID)
	if _, ok := row["bgRunning"]; ok {
		t.Fatalf("runtime without task capability must omit bgRunning: %+v", row)
	}
}
