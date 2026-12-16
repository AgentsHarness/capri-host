package runtime

import (
	"errors"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestBranchReusesOnlyMatchingArchiveDiscovery(t *testing.T) {
	manager := newTestManager(t.TempDir(), &testDriver{kind: "codex"})
	defer manager.Shutdown()
	parent := Record{
		Runtime: "codex", NativeID: "original", Cwd: t.TempDir(),
		Permission: "read-only", Plan: new(true), Model: "selected", Effort: "high",
		Context: &capri.ContextUsage{Size: 65536, Used: new(int64(7000))},
	}
	child := &protocol.DiscoveredSession{HistorySource: protocol.HistorySource{
		ID: uniqueID("codex"), NativeID: "new-thread", Cwd: parent.Cwd,
	}}
	result := capri.BranchResult{SessionID: child.ID, RuntimeID: "codex", Cwd: child.Cwd}
	// The archive scan discovered the native child before the creator
	// finished verifying its prefix and receiving the fork response.
	discovered := manager.newSession(Record{
		ID: child.ID, NativeID: child.NativeID, Runtime: "codex", Cwd: child.Cwd,
		NativeReplay: true, Persisted: true, Title: "discovered",
	})
	manager.sessions[child.ID] = discovered
	if data, err := manager.registerArchiveBranch(parent, child, result, true); err != nil || data.Warning != "" || manager.sessions[child.ID] != discovered {
		t.Fatal("failed to reuse discovery", data, err)
	}
	record, err := readRecord(discovered.path(".json"))
	if err != nil || record.Permission != parent.Permission || record.Plan == nil || !*record.Plan || record.Model != parent.Model || record.Effort != parent.Effort ||
		record.Context == nil || record.Context.Size != parent.Context.Size || record.Context.Used != nil || parent.Context.Used == nil || discovered.record.Title != "discovered" {
		t.Fatal("inconsistent branch settings", record, err)
	}
	for _, invalid := range []protocol.HistorySource{
		{ID: child.ID, NativeID: "different", Cwd: parent.Cwd},
		{ID: child.ID, NativeID: child.NativeID, Cwd: t.TempDir()},
	} {
		if _, err := manager.registerArchiveBranch(parent, &protocol.DiscoveredSession{HistorySource: invalid}, result, false); !errors.Is(err, protocol.ErrConflict) {
			t.Fatal("merged a different native session", invalid, err)
		}
	}
}
