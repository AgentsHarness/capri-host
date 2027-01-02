package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type testDriver struct {
	kind  string
	peers sync.Map
}

type testPeer struct {
	opened protocol.OpenOptions
	done   chan struct{}
	emit   func(protocol.Event)
	ask    func(protocol.Interaction, func(protocol.Answer) error)
	calls  int
}

func (driver *testDriver) Info() capri.RuntimeInfo {
	return capri.RuntimeInfo{ID: driver.kind, Name: driver.kind, Available: true, Capabilities: map[string]bool{capri.FollowUp: true, capri.Steer: true, capri.ClientResponseCap: true, capri.SessionInfo: true, capri.SessionStats: true}}
}
func (driver *testDriver) Open(_ context.Context, record protocol.OpenOptions, sink protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	peer := &testPeer{opened: record, done: make(chan struct{}), emit: sink.Emit, ask: sink.Ask}
	if record.NativeID == "" {
		record.NativeID = "shared-native-id"
	}
	driver.peers.Store(record.ID, peer)
	return peer, protocol.OpenResult{NativeID: record.NativeID}, nil
}
func (driver *testDriver) get(id string) *testPeer {
	peer, _ := driver.peers.Load(id)
	return peer.(*testPeer)
}
func (peer *testPeer) Done() <-chan struct{}                        { return peer.done }
func (peer *testPeer) Close()                                       { close(peer.done) }
func (peer *testPeer) Start(context.Context, protocol.Prompt) error { peer.calls++; return nil }
func (peer *testPeer) Cancel(context.Context) error {
	peer.emit(protocol.Event{Type: "cancelled"})
	return nil
}

func newTestManager(dir string, drivers ...protocol.Driver) *Manager {
	return New(Config{HostID: "host", Dir: dir, Preferred: "pi"}, drivers...)
}

func createForTest(test *testing.T, manager *Manager, kind, cwd string) string {
	test.Helper()
	id, err := manager.CreateSession(test.Context(), capri.SessionConfig{Cwd: cwd, RuntimeID: kind})
	if err != nil {
		test.Fatal(err)
	}
	return id
}

func sendForTest(test *testing.T, manager *Manager, id, pid string) {
	test.Helper()
	_, _, err := manager.PromptWithOpts(test.Context(), id, []capri.ContentBlock{{"type": "text", "text": pid}}, capri.PromptOpts{Meta: map[string]any{"promptId": pid}})
	if err != nil {
		test.Fatal(err)
	}
}

type askingOpenDriver struct {
	*testDriver
	checkPending func()
}

func (driver *askingOpenDriver) Open(_ context.Context, _ protocol.OpenOptions, sink protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	sink.Ask(protocol.Interaction{Kind: protocol.Input, AllowInput: true}, func(protocol.Answer) error { return nil })
	driver.checkPending()
	return nil, protocol.OpenResult{}, protocol.ErrConflict
}

func TestPendingInteractionDuringOpen(t *testing.T) {
	dir := t.TempDir()
	driver := &askingOpenDriver{testDriver: &testDriver{kind: "pi"}}
	m := newTestManager(dir, driver)
	defer m.Shutdown()
	current := m.newSession(Record{ID: "pi_stored", Runtime: "pi", Cwd: dir})
	m.sessions["pi_stored"] = current
	driver.checkPending = func() {
		status := m.Snapshot()
		summary := m.HostSummary()
		if len(status.Roster) != 0 || len(status.PendingRequests) != 1 || summary.PendingCount != 1 || summary.Busy || !summary.Ready {
			t.Fatalf("opening session: roster=%d pending=%d summary=%+v", len(status.Roster), len(status.PendingRequests), summary)
		}
	}
	if err := current.open(t.Context()); !errors.Is(err, protocol.ErrConflict) {
		t.Fatal(err)
	}
	if _, found := m.residents.Load(current); found || m.HostSummary().PendingCount != 0 || len(m.Snapshot().PendingRequests) != 0 {
		t.Fatal("failed open left a resident session or pending interaction")
	}
}

func TestRuntimeRoutingAndEventSequence(test *testing.T) {
	dir := test.TempDir()
	piDriver, other := &testDriver{kind: "pi"}, &testDriver{kind: "dsh"}
	manager := newTestManager(dir, piDriver, other)
	defer manager.Shutdown()
	ch, unsubscribe := manager.Subscribe()
	defer unsubscribe()
	first := createForTest(test, manager, "", dir)
	second := createForTest(test, manager, "dsh", dir)
	if first == second || !manager.Snapshot().Ready || manager.Snapshot().DefaultRuntimeID != "pi" {
		test.Fatal("incorrect default or collision")
	}
	if _, err := manager.CreateSession(test.Context(), capri.SessionConfig{RuntimeID: "missing"}); err == nil {
		test.Fatal("unknown runtime accepted")
	}
	sendForTest(test, manager, first, "one")
	sendForTest(test, manager, first, "one")
	sendForTest(test, manager, second, "two")
	if piDriver.get(first).calls != 1 || other.get(second).calls != 1 {
		test.Fatal("duplicate delivery")
	}
	manager.bus.Publish(capri.Event{"type": "chunk", "sessionId": "legacy", "text": "grok"})
	piDriver.get(first).emit(protocol.Event{Type: "chunk", Text: "pi"})
	other.get(second).emit(protocol.Event{Type: "chunk", Text: "dsh"})
	manager.CancelWithMeta(first, nil)
	if summary := manager.HostSummary(); !summary.Busy || !summary.Ready || summary.HostID != "host" {
		test.Fatalf("second turn should still be active: %+v", summary)
	}
	if manager.SessionStateOf(first).Busy || !manager.SessionStateOf(second).Busy {
		test.Fatal("cancel crossed sessions")
	}
	want := map[string]string{"legacy": "grok", first: "pi", second: "dsh"}
	high := manager.LastSeq()
	for seq := uint64(1); seq <= high; seq++ {
		select {
		case event := <-ch:
			if event["seq"] != seq {
				test.Fatalf("got %v want %d", event, seq)
			}
			if event["type"] == "chunk" {
				sid := event["sessionId"].(string)
				if want[sid] != event["text"] {
					test.Fatalf("misrouted %v", event)
				}
				delete(want, sid)
			}
		case <-time.After(time.Second):
			test.Fatal("event missing")
		}
	}
	if len(want) != 0 {
		test.Fatal(want)
	}
}

func TestRuntimeResumeAndPages(test *testing.T) {
	dir := test.TempDir()
	driver := &testDriver{kind: "pi"}
	manager := newTestManager(dir, driver)
	id := createForTest(test, manager, "pi", dir)
	sendForTest(test, manager, id, "first")
	peer := driver.get(id)
	peer.emit(protocol.Event{Type: "chunk", Text: "ab"})
	peer.emit(protocol.Event{Type: "chunk", Text: "cd"})
	page, err := manager.SessionUpdates(test.Context(), id, dir)
	if err != nil || len(page.Updates) != 2 {
		test.Fatal(page, err)
	}
	peer.emit(protocol.Event{Type: "done"})
	current, _ := manager.lookup(id)
	current.evict(time.Now().Add(time.Minute))
	sendForTest(test, manager, id, "second")
	peer.emit(protocol.Event{Type: "done"})
	if !manager.SessionStateOf(id).Busy || driver.get(id) == peer {
		test.Fatal("stale callback changed new generation")
	}
	driver.get(id).emit(protocol.Event{Type: "done"})
	manager.Shutdown()
	restored := newTestManager(dir, driver)
	defer restored.Shutdown()
	last := 1
	page, err = restored.SessionUpdates(test.Context(), id, dir, capri.SessionUpdatesOpts{TurnIndex: &last})
	if err != nil || page.TotalCount != 5 || len(page.Updates) != 2 || page.PromptStarts[1] != 3 || page.Updates[0].(map[string]any)["msgSeq"] != 3 {
		test.Fatal(page, err)
	}
	if _, err := restored.LoadSession(test.Context(), id, dir+"/other"); err == nil {
		test.Fatal("accepted foreign cwd")
	}
	if len(restored.Snapshot().Roster) != 0 {
		test.Fatal("reading history launched a process")
	}
}

func TestLegacyRecordAndStaleTurn(t *testing.T) {
	dir := t.TempDir()
	index := filepath.Join(dir, "sessions")
	if err := os.MkdirAll(index, 0700); err != nil {
		t.Fatal(err)
	}
	const id = "example_00000000000000000000000000000000"
	raw := fmt.Sprintf(`{"sessionId":%q,"runtimeId":"example","nativeId":"old","cwd":%q,"file":"native.jsonl","persisted":true,"model":"alpha","effort":"high","timedTurns":2,"firstTokenMs":400,"context":{"size":8000,"used":0}}`, id, dir)
	if err := os.WriteFile(filepath.Join(index, id+".json"), []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	driver := &testDriver{kind: "example"}
	m := newTestManager(dir, driver)
	defer m.Shutdown()
	rows, _, _, err := m.ListSessions(t.Context())
	if err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	if row := rows[0].(map[string]any); row["currentModelId"] != "alpha" || row["reasoningEffort"] != "high" {
		t.Fatal("missing persisted selection in session list", row)
	}
	limit := 1
	recent, err := m.WorkspaceSummaries(t.Context(), &limit)
	if err != nil {
		t.Fatal(err)
	}
	if item := recent.([]any)[0].(map[string]any); item["current_model_id"] != "alpha" || item["reasoning_effort"] != "high" {
		t.Fatal("missing persisted selection in workspace summaries", item)
	}
	loaded, err := m.ResumeSession(t.Context(), id, dir)
	models, _ := loaded["models"].(map[string]any)
	if err != nil || models["currentModelId"] != "alpha" || models["reasoningEffort"] != "high" || len(m.Snapshot().Roster) != 0 {
		t.Fatal("resume should return the persisted selection without launching a peer", loaded, err)
	}
	sendForTest(t, m, id, "one")
	p := driver.get(id)
	if got := p.opened; got.NativeID != "old" || got.File != "native.jsonl" || !got.RequireFile || got.Model != "alpha" || got.Effort != "high" {
		t.Fatal(got)
	}
	p.emit(protocol.Event{Type: protocol.Done, TurnID: "one"})
	sendForTest(t, m, id, "two")
	p.emit(protocol.Event{Type: protocol.Failed, TurnID: "one", Text: "late"})
	if !m.SessionStateOf(id).Busy {
		t.Fatal("stale terminal closed the current turn")
	}
	p.emit(protocol.Event{Type: protocol.Done, TurnID: "two"})
	stats, err := m.SessionStats(t.Context(), dir, id)
	if err != nil || stats.FirstTokenAvgMs != 200 || stats.Context.Used == nil || *stats.Context.Used != 0 {
		t.Fatal(stats, err)
	}
	if _, err := m.SessionUpdates(t.Context(), id, dir+"/other"); !errors.Is(err, protocol.ErrNotFound) {
		t.Fatal("history accepted a different workspace", err)
	}
}

func TestInteractionTimeoutAndRetiredPeer(t *testing.T) {
	dir := t.TempDir()
	driver := &testDriver{kind: "example"}
	m := newTestManager(dir, driver)
	defer m.Shutdown()
	id := createForTest(t, m, driver.kind, dir)
	sendForTest(t, m, id, "one")
	p := driver.get(id)
	answers := make(chan protocol.Answer, 2)
	reply := func(answer protocol.Answer) error { answers <- answer; return nil }
	p.ask(protocol.Interaction{Title: "prompt", Kind: protocol.Input, AllowInput: true, Timeout: 10 * time.Millisecond}, reply)
	select {
	case answer := <-answers:
		if !answer.Cancelled || len(m.Snapshot().PendingRequests) != 0 {
			t.Fatal(answer)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("approval never expired")
	}
	m.CancelWithMeta(id, nil)
	if _, err := m.CloseSession(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	p.ask(protocol.Interaction{Title: "stale", Kind: protocol.Permission}, reply)
	if m.SessionStateOf(id).AwaitingInput {
		t.Fatal("retired peer opened an approval")
	}
}

func TestRuntimeConcurrentCreates(test *testing.T) {
	dir := test.TempDir()
	manager := newTestManager(dir, &testDriver{kind: "pi"})
	defer manager.Shutdown()
	var group sync.WaitGroup
	for index := range 12 {
		cwd := test.TempDir()
		group.Go(func() {
			id, err := manager.CreateSession(test.Context(), capri.SessionConfig{Cwd: cwd})
			if err != nil {
				test.Error(err)
				return
			}
			if manager.SessionStateOf(id).Cwd != cwd {
				test.Errorf("wrong session for request %d", index)
			}
			manager.Snapshot()
		})
	}
	group.Wait()
	if len(manager.all()) != 12 {
		test.Fatal("lost sessions")
	}
}

func TestRecentSessionRowsRankUpdatesBeforeActivity(t *testing.T) {
	var sessions []*session
	for _, stamp := range []int64{1, 9, 5, 3, 10, 2, 7, 8, 9} {
		sessions = append(sessions, &session{record: Record{Updated: stamp}})
	}
	sessions[0].lastActionAt = 99
	sessions[8].lastActionAt = 20
	for _, limit := range []int{-1, 0, 1, 2, 3, 4, 8, 9, 100} {
		rows := recentSessionRows(sessions, limit)
		want := []int64{10, 20, 9, 8, 7, 5, 3, 2, 99}
		if len(rows) != max(0, min(limit, len(want))) {
			t.Fatalf("limit %d: got %d rows", limit, len(rows))
		}
		for i, row := range rows {
			if row.LastActiveAt != want[i] {
				t.Fatalf("limit %d row %d: got activity %d, want %d", limit, i, row.LastActiveAt, want[i])
			}
		}
	}
}

func TestWorkspaceSummariesWithAndWithoutGrok(test *testing.T) {
	dir := test.TempDir()
	manager := newTestManager(dir, &testDriver{kind: "pi"})
	defer manager.Shutdown()
	id := createForTest(test, manager, "pi", dir)
	raw, err := manager.WorkspaceSummaries(test.Context(), nil)
	if err != nil {
		test.Fatal(err)
	}
	groups := raw.(map[string]any)["all_sessions"].(map[string]any)
	if len(groups[dir].([]any)) != 1 {
		test.Fatalf("missing workspace %v", groups)
	}
	current := manager.SessionStateOf(id)
	past := map[string]any{"updated_at": "2020-01-02T00:00:00Z"}
	future := map[string]any{"updated_at": "2099-01-02T00:00:00Z"}
	merged := recentSummaries([]any{future, past}, []capri.SessionState{*current}, 2)
	if len(merged) != 2 || merged[1].(map[string]any)["info"].(map[string]any)["id"] != id {
		test.Fatal(merged)
	}
}

func TestSteerStaysInTurnBeforeQueuedFollowUp(t *testing.T) {
	dir := t.TempDir()
	driver := &testDriver{kind: "pi"}
	manager := newTestManager(dir, driver)
	defer manager.Shutdown()
	id := createForTest(t, manager, "pi", dir)
	before := manager.LastSeq()
	events, unsubscribe := manager.Subscribe()
	defer unsubscribe()
	sendForTest(t, manager, id, "first")
	sendForTest(t, manager, id, "later")
	_, _, err := manager.PromptWithOpts(t.Context(), id, []capri.ContentBlock{{"type": "text", "text": "note"}},
		capri.PromptOpts{Meta: map[string]any{"promptId": "now", "streamingBehavior": "steer"}})
	if err != nil {
		t.Fatal(err)
	}
	peer := driver.get(id)
	peer.emit(protocol.Event{Type: protocol.Dequeue})
	queue := manager.QueueStatus(id)
	if queue["runningPromptId"] != "first" || len(queue["entries"].([]any)) != 1 {
		t.Fatalf("steering replaced the running prompt: %v", queue)
	}
	peer.emit(protocol.Event{Type: protocol.Dequeue})
	if manager.QueueStatus(id)["runningPromptId"] != "later" {
		t.Fatal("follow-up did not take over")
	}
	peer.emit(protocol.Event{Type: protocol.Done})
	var sequence []string
	for n := manager.LastSeq() - before; n > 0; n-- {
		var event capri.Event
		select {
		case event = <-events:
		case <-time.After(time.Second):
			t.Fatal("missing turn event", sequence)
		}
		switch event["type"] {
		case "session_interjection":
			sequence = append(sequence, "steer:"+event["params"].(map[string]any)["text"].(string))
		case "user_chunk":
			sequence = append(sequence, "user:"+event["text"].(string))
		case "done":
			sequence = append(sequence, "done:"+event["meta"].(map[string]any)["promptId"].(string))
		}
	}
	if fmt.Sprint(sequence) != "[user:first steer:note done:first user:later done:later]" {
		t.Fatal(sequence)
	}
	page, err := manager.SessionUpdates(t.Context(), id, dir)
	if err != nil || len(page.PromptStarts) != 2 || page.PromptPreviews[0] != "first" {
		t.Fatal(page, err)
	}
}

func TestDialogOwnershipAndQueue(test *testing.T) {
	dir := test.TempDir()
	driver := &testDriver{kind: "pi"}
	manager := newTestManager(dir, driver)
	defer manager.Shutdown()
	first, second := createForTest(test, manager, "pi", dir), createForTest(test, manager, "pi", dir)
	var reply string
	for _, id := range []string{first, second} {
		sendForTest(test, manager, id, "one")
		driver.get(id).ask(protocol.Interaction{Kind: protocol.Permission, Title: "same", Options: []protocol.Option{{ID: "allow", Label: "allow"}, {ID: "deny", Label: "deny"}}}, func(answer protocol.Answer) error {
			reply = fmt.Sprint(id, answer.OptionID, answer.Cancelled)
			return nil
		})
	}
	pending := manager.Snapshot().PendingRequests
	if len(pending) != 2 || pending[0].RequestID == pending[1].RequestID {
		test.Fatal("approval collision")
	}
	result := map[string]any{"outcome": "accepted", "optionId": "allow"}
	if err := manager.RespondInteraction(answerFor(pending[0], result)); err != nil || reply != pending[0].SessionID+"allowfalse" {
		test.Fatal(reply, err)
	}
	if err := manager.RespondInteraction(answerFor(pending[0], result)); err == nil {
		test.Fatal("double approval")
	}
	if len(manager.Snapshot().PendingRequests) != 1 {
		test.Fatal("cleared unrelated prompt")
	}
	sendForTest(test, manager, first, "two")
	driver.get(first).emit(protocol.Event{Type: "dequeue"})
	if manager.QueueStatus(first)["runningPromptId"] != "two" {
		test.Fatal("lost queued prompt")
	}
}

func TestTurnCompletedCarriesPerTurnPromptText(t *testing.T) {
	dir := t.TempDir()
	driver := &testDriver{kind: "pi"}
	manager := newTestManager(dir, driver)
	defer manager.Shutdown()
	ch, unsub := manager.Subscribe()
	defer unsub()

	id := createForTest(t, manager, "pi", dir)
	for _, tc := range []struct {
		pid  string
		text string
	}{
		{"p1", "第一轮：排查登录超时"},
		{"p2", "第二轮：加上浏览器通知"},
	} {
		if _, _, err := manager.PromptWithOpts(t.Context(), id, []capri.ContentBlock{{"type": "text", "text": tc.text}}, capri.PromptOpts{Meta: map[string]any{"promptId": tc.pid}}); err != nil {
			t.Fatal(err)
		}
		driver.get(id).emit(protocol.Event{Type: protocol.Done})
		var gotCompleted, gotDone string
		deadline := time.After(2 * time.Second)
		for gotCompleted == "" || gotDone == "" {
			select {
			case ev := <-ch:
				switch ev["type"] {
				case "turn_completed":
					gotCompleted, _ = ev["promptText"].(string)
				case "done":
					gotDone, _ = ev["promptText"].(string)
				}
			case <-deadline:
				t.Fatalf("timed out waiting for turn %s events: completed=%q done=%q", tc.pid, gotCompleted, gotDone)
			}
		}
		if gotCompleted != tc.text || gotDone != tc.text {
			t.Fatalf("turn %s promptText mismatch: completed=%q done=%q want=%q", tc.pid, gotCompleted, gotDone, tc.text)
		}
	}
}
