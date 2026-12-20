package runtime

import (
	"context"
	"errors"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/pi"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

type missingDraftDriver struct{ testDriver }

func (d *missingDraftDriver) Open(ctx context.Context, opts protocol.OpenOptions, sink protocol.Sink) (protocol.Peer, protocol.OpenResult, error) {
	if opts.NativeID != "" {
		return nil, protocol.OpenResult{}, protocol.ErrNoRollout
	}
	if _, reopened := d.peers.Load(opts.ID); reopened {
		opts.NativeID = "new-native-id"
	}
	return d.testDriver.Open(ctx, opts, sink)
}

func TestOnlyEmptyDraftCanRecoverMissingRollout(t *testing.T) {
	for _, kind := range []string{"draft", "message", "local-log", "native-history"} {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			driver := &missingDraftDriver{testDriver{kind: "codex"}}
			manager := newTestManager(dir, driver)
			defer manager.Shutdown()
			id := createForTest(t, manager, "codex", dir)
			current, _ := manager.lookup(id)
			switch kind {
			case "message":
				sendForTest(t, manager, id, "original")
				driver.get(id).emit(protocol.Event{Type: protocol.Done})
			case "local-log":
				if err := os.WriteFile(current.path(".jsonl"), []byte("{}\n"), 0600); err != nil {
					t.Fatal(err)
				}
			case "native-history":
				current.mu.Lock()
				current.record.NativeReplay, current.record.Persisted = true, true
				current.mu.Unlock()
			}
			if _, err := manager.CloseSession(t.Context(), id); err != nil {
				t.Fatal(err)
			}
			current.op.Lock()
			err := current.open(t.Context())
			current.op.Unlock()
			if kind == "draft" && err != nil || kind != "draft" && !errors.Is(err, protocol.ErrNoRollout) {
				t.Fatalf("unexpected recovery result: %v", err)
			}
			record, err := readRecord(current.path(".json"))
			want := "shared-native-id"
			if kind == "draft" {
				want = "new-native-id"
			}
			if err != nil || record.ID != id || record.NativeID != want {
				t.Fatalf("%+v, %v", record, err)
			}
		})
	}
}

// Exercise the real Pi limits without launching a subprocess.
type idleDriver struct{ testDriver }

func (*idleDriver) IdleLimits() (int, time.Duration) { return (pi.Driver{}).IdleLimits() }

func TestPiIdleLRU(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		driver := &idleDriver{testDriver{kind: "pi"}}
		manager := newTestManager(dir, driver, &testDriver{kind: "dsh"})
		defer manager.Shutdown()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go manager.Collect(ctx, 15*time.Minute)
		resident := func(id string, want bool) {
			t.Helper()
			synctest.Wait()
			current, _ := manager.lookup(id)
			if _, _, got := current.snapshot(); got != want {
				t.Fatalf("resident %s = %v, want %v", id, got, want)
			}
		}
		other := createForTest(t, manager, "dsh", dir)
		first := createForTest(t, manager, "pi", dir)
		time.Sleep(time.Second)
		second := createForTest(t, manager, "pi", dir)
		old := driver.get(second)
		beforeResume := time.Now()
		time.Sleep(time.Second)
		if _, err := manager.ResumeSession(ctx, first, dir); err != nil {
			t.Fatal(err)
		}
		current, _ := manager.lookup(first)
		if current.evict(beforeResume) {
			t.Fatal("evicted a session touched after candidate selection")
		}
		time.Sleep(time.Second)
		third := createForTest(t, manager, "pi", dir)
		resident(second, false)
		resident(first, true)
		resident(third, true)
		if _, err := manager.LoadSession(ctx, second, dir); err != nil {
			t.Fatal(err)
		}
		resident(second, false)
		sendForTest(t, manager, second, "reopen")
		reopened := driver.get(second)
		if old == reopened || reopened.opened.NativeID != "shared-native-id" || reopened.calls != 1 {
			t.Fatal("evicted session failed to resume")
		}
		old.emit(protocol.Event{Type: protocol.Done})
		resident(first, true)
		resident(third, true)
		if !manager.SessionStateOf(second).Busy {
			t.Fatal("retired peer finished the new turn")
		}
		time.Sleep(time.Second)
		reopened.emit(protocol.Event{Type: protocol.Done})
		resident(first, false)
		// A branch read holds op without changing the idle deadline.
		reading, _ := manager.lookup(third)
		reading.op.Lock()
		time.Sleep(2*time.Minute - time.Second)
		synctest.Wait()
		reading.op.Unlock()
		resident(third, true)
		time.Sleep(500 * time.Millisecond)
		resident(third, false)
		resident(second, true)
		time.Sleep(500 * time.Millisecond)
		resident(second, false)
		resident(other, true)
		time.Sleep(13 * time.Minute)
		resident(other, false)
	})
}

func TestIdleEvictionProtectsWork(t *testing.T) {
	dir := t.TempDir()
	driver := &idleDriver{testDriver{kind: "pi"}}
	manager := newTestManager(dir, driver)
	defer manager.Shutdown()
	id := createForTest(t, manager, "pi", dir)
	current, _ := manager.lookup(id)
	peer := driver.get(id)
	expired := time.Now().Add(time.Hour)
	sendForTest(t, manager, id, "running")
	if manager.IdleForUpdate() || current.evict(expired) {
		t.Fatal("treated a running turn as idle")
	}
	peer.emit(protocol.Event{Type: protocol.Done})
	peer.emit(protocol.Event{Type: protocol.CompactStarted, Compaction: &protocol.Compaction{}})
	if manager.IdleForUpdate() || current.evict(expired) {
		t.Fatal("treated a compacting peer as idle")
	}
	peer.emit(protocol.Event{Type: protocol.CompactCompleted, Compaction: &protocol.Compaction{}})
	peer.ask(protocol.Interaction{Kind: protocol.Permission, Options: []protocol.Option{{ID: "once", Label: "Allow"}}}, func(protocol.Answer) error {
		if current.evict(expired) {
			t.Fatal("evicted during a reply")
		}
		// The old reply must neither pin nor update a replacement peer.
		if _, err := manager.CloseSession(t.Context(), id); err != nil {
			t.Fatal(err)
		}
		sendForTest(t, manager, id, "replacement")
		driver.get(id).emit(protocol.Event{Type: protocol.Done})
		current.mu.Lock()
		defer current.mu.Unlock()
		if !current.idleLocked() {
			t.Fatal("old reply pinned the replacement peer")
		}
		return nil
	})
	if manager.IdleForUpdate() || current.evict(expired) {
		t.Fatal("treated a pending approval as idle")
	}
	request := manager.Snapshot().PendingRequests[0]
	if err := manager.RespondInteraction(answerFor(request, map[string]any{"outcome": "cancelled"})); err != nil {
		t.Fatal(err)
	}
	if !manager.IdleForUpdate() || !current.evict(expired) {
		t.Fatal("peer not released after approval")
	}
}
