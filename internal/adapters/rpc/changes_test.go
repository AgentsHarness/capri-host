package rpc

import (
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/timeline"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestRPCChangesCapabilityAndExtension(t *testing.T) {
	for _, kind := range []string{"codex", "dsh", "agy"} {
		d := &Driver{Kind: kind, Bin: "/usr/bin/true"}
		if !d.Info().Capabilities[capri.CatalogChanges] {
			t.Fatalf("%s missing catalog.changes capability", kind)
		}
		found := false
		for _, ext := range d.SessionExtensions() {
			if ext.Name == "changes" && ext.Capability == capri.CatalogChanges && ext.Run != nil {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("%s missing changes extension", kind)
		}
	}
}

func TestCodexLiveTurnDiffAndAGYOfflineEmpty(t *testing.T) {
	cwd := t.TempDir()
	home := t.TempDir()
	t.Setenv("CODEX_HOME", home)
	t.Setenv("HOME", home)

	// Codex: live turn/diff/updated surfaces even when no rollout exists yet.
	codex := &Driver{Kind: "codex", Bin: "/usr/bin/true", Env: []string{"CODEX_HOME=" + home}}
	p := &peer{driver: codex, id: "thr_1", publicID: "codex_1", cwd: cwd, turn: "turn_1"}
	codex.peers = map[string]*peer{"thr_1": p}
	p.codexEvent("turn/diff/updated", object{
		"diff": "--- a/live.go\n+++ b/live.go\n@@ -1 +1 @@\n-old\n+new\n",
	}, nil)
	res, err := codex.sessionChanges(t.Context(), protocol.HistorySource{ID: "codex_1", NativeID: "thr_1", Cwd: cwd}, nil)
	if err != nil {
		t.Fatalf("codex sessionChanges failed: %v", err)
	}
	files := res.(object)["files"].([]timeline.SessionDiffFile)
	if len(files) != 1 || files[0].Path != "live.go" || files[0].Additions != 1 || files[0].Deletions != 1 {
		t.Fatalf("unexpected codex live files: %+v", files)
	}

	// turn/started clears previous turn diff.
	p.codexEvent("turn/started", object{"turn": object{"id": "turn_2"}}, nil)
	p.mu.Lock()
	if p.codex.turnDiff != "" {
		t.Fatalf("expected turnDiff cleared on turn/started, got %q", p.codex.turnDiff)
	}
	p.mu.Unlock()

	// AGY: returns empty list cleanly when local DB is absent (never spawns agy acp).
	agy := &Driver{Kind: "agy", Bin: "/nonexistent/agy", Env: []string{"HOME=" + home}}
	agyRes, err := agy.sessionChanges(t.Context(), protocol.HistorySource{ID: "agy_1", NativeID: "conv_1", Cwd: cwd}, nil)
	if err != nil {
		t.Fatalf("agy sessionChanges failed: %v", err)
	}
	if agyFiles := agyRes.(object)["files"].([]timeline.SessionDiffFile); len(agyFiles) != 0 {
		t.Fatalf("expected empty agy files offline, got %+v", agyFiles)
	}

	// DSH: detached session with no native history returns empty cleanly.
	dsh := &Driver{Kind: "dsh", Bin: "/nonexistent/dsh", Env: []string{"DSH_HOME=" + home}}
	dshRes, err := dsh.sessionChanges(t.Context(), protocol.HistorySource{ID: "dsh_1", NativeID: "s_1", Cwd: cwd}, nil)
	if err != nil {
		t.Fatalf("dsh sessionChanges failed: %v", err)
	}
	if dshFiles := dshRes.(object)["files"].([]timeline.SessionDiffFile); len(dshFiles) != 0 {
		t.Fatalf("expected empty dsh files offline, got %+v", dshFiles)
	}
}
