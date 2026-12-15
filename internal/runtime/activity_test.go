package runtime

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

type mismatchedTaskDriver struct{ testDriver }

func (d *mismatchedTaskDriver) Info() capri.RuntimeInfo {
	info := d.testDriver.Info()
	info.Capabilities[capri.TaskKill] = true
	return info
}

func (*mismatchedTaskDriver) KillActivityTask(context.Context, protocol.HistorySource, string, string) (capri.TaskKillResult, error) {
	return capri.TaskKillResult{TaskID: "foreign", Outcome: "killed"}, nil
}

func TestTaskKillRequiresMatchingReceipt(t *testing.T) {
	dir := t.TempDir()
	m := newTestManager(dir, &mismatchedTaskDriver{testDriver{kind: "worker"}})
	defer m.Shutdown()
	var req capri.ActivityRequest
	req.SessionID = createForTest(t, m, "worker", dir)
	if _, err := m.ActivityAction(t.Context(), req, capri.TaskKill); !errors.Is(err, protocol.ErrInvalid) {
		t.Fatalf("empty task id: %v", err)
	}
	req.TaskID = "local"
	if result, err := m.ActivityAction(t.Context(), req, capri.TaskKill); !errors.Is(err, protocol.ErrConflict) || result != nil {
		t.Fatalf("misattributed receipt: %+v, %v", result, err)
	}
}

type mismatchedActivityStore struct{ *ownedStore }

func (s mismatchedActivityStore) SessionStateOf(string) *capri.SessionState {
	return &capri.SessionState{SessionID: "other", Cwd: s.cwd}
}

func TestSubagentMessageRequiresMatchingParent(t *testing.T) {
	dir := t.TempDir()
	store := mismatchedActivityStore{newOwnedStore("worker", dir)}
	m := newTestManager(dir, store)
	defer m.Shutdown()
	req := capri.ActivityRequest{Target: capri.Target{SessionID: store.id, Cwd: dir}}
	req.AgentAddress = "child"
	if _, err := m.ActivityAction(t.Context(), req, capri.SubagentMessage); !errors.Is(err, protocol.ErrInvalid) {
		t.Fatalf("empty content: %v", err)
	}
	req.Content = []any{map[string]any{"type": "text", "text": "message"}}
	if _, err := m.ActivityAction(t.Context(), req, capri.SubagentMessage); !errors.Is(err, protocol.ErrNotFound) {
		t.Fatalf("mismatched parent: %v", err)
	}
}

func TestActivitySourceState(t *testing.T) {
	blocked := make(chan struct{})
	defer close(blocked)
	got := activitySource(true, 10*time.Millisecond, func(context.Context) (protocol.ActivityRows[string], error) {
		<-blocked
		return protocol.ActivityRows[string]{}, nil
	})
	if got.State != "failed" || got.Reason != "timeout" || got.Complete || got.Items == nil {
		t.Fatal(got)
	}
	for _, tc := range []struct {
		enabled, partial bool
		err              error
		state, reason    string
		complete         bool
	}{
		{false, false, nil, "unsupported", "", false},
		{true, false, protocol.ErrUnsupported, "unsupported", "", false},
		{true, false, errors.New("private provider details"), "failed", "unavailable", false},
		{true, true, nil, "ok", "", false},
		{true, false, nil, "ok", "", true},
	} {
		got := activitySource(tc.enabled, time.Second, func(context.Context) (protocol.ActivityRows[string], error) {
			if !tc.enabled {
				panic("unsupported source called")
			}
			return protocol.ActivityRows[string]{Partial: tc.partial}, tc.err
		})
		if got.State != tc.state || got.Reason != tc.reason || got.Complete != tc.complete || got.At == 0 || got.Items == nil {
			t.Fatal(got)
		}
	}
}

type probeDriver struct {
	testDriver
	probe []capri.ActivityProcess
}

func (d *probeDriver) ActivityProbe(context.Context, protocol.HistorySource) (protocol.ActivityRows[capri.ActivityProcess], error) {
	return protocol.ActivityRows[capri.ActivityProcess]{Items: d.probe}, nil
}

func (d *probeDriver) ActivityTasks(context.Context, protocol.HistorySource) (protocol.ActivityRows[capri.ActivityTask], error) {
	return protocol.ActivityRows[capri.ActivityTask]{Items: []capri.ActivityTask{{TaskID: "owned"}}}, nil
}

func TestActivityProbeAuthority(t *testing.T) {
	driver := &probeDriver{testDriver: testDriver{kind: "worker"}}
	read := func(probe ...capri.ActivityProcess) capri.Activity {
		driver.probe = probe
		return readActivity(driver, map[string]bool{capri.TaskList: true, capri.TaskProbe: true}, protocol.HistorySource{ID: "parent"})
	}
	owned := capri.ActivityProcess{TaskID: "owned"}
	other := capri.ActivityProcess{TaskID: "other"}
	if got := read(owned, other, other); !got.Probe.Complete || len(got.Probe.Items) != 2 || got.Detached == nil || len(*got.Detached) != 1 || (*got.Detached)[0] != other {
		t.Fatalf("invalid process set: %+v", got)
	}
	if got := read(capri.ActivityProcess{}, other); got.Probe.Complete || len(got.Probe.Items) != 1 || got.Detached != nil {
		t.Fatalf("invalid probe asserted absence: %+v", got)
	}
	if got := read(); !got.Probe.Complete || got.Detached == nil || len(*got.Detached) != 0 {
		t.Fatalf("empty probe failed to clear hint: %+v", got)
	}
}
