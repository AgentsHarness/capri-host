package runtime

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/pi"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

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
	if current.evict(expired) {
		t.Fatal("evicted a running turn")
	}
	peer.emit(protocol.Event{Type: protocol.Done})
	peer.emit(protocol.Event{Type: protocol.CompactStarted, Compaction: &protocol.Compaction{}})
	if current.evict(expired) {
		t.Fatal("evicted a compacting peer")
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
	if current.evict(expired) {
		t.Fatal("evicted a pending approval")
	}
	request := manager.Snapshot().PendingRequests[0]
	if err := manager.RespondInteraction(answerFor(request, map[string]any{"outcome": "cancelled"})); err != nil {
		t.Fatal(err)
	}
	if !current.evict(expired) {
		t.Fatal("peer not released after approval")
	}
}
