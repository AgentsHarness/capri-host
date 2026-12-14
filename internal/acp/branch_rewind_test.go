package acp

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestBranchLocatorSurvivesOnlyOnItsNativePath(t *testing.T) {
	home := t.TempDir()
	b, w := historyBridge(t, home)
	source := protocol.HistorySource{ID: "sess-1", Cwd: "/ws"}
	lines := []string{
		histEnvelope(source.ID, 1, 0, msgUserChunk("same")),
		histEnvelope(source.ID, 2, 0, msgAgentChunk("first")),
		histEnvelope(source.ID, 3, 0, msgUserChunk("same")),
		histEnvelope(source.ID, 4, 0, msgAgentChunk("second")),
	}
	list := func() []any {
		writeSessionFile(t, home, source.Cwd, source.ID, lines)
		result, err := b.Branch(t.Context(), source, "list", "")
		if err != nil {
			t.Fatal(err)
		}
		return result.Data["messages"].([]any)
	}
	old := list()
	lines = append(lines, histEnvelope(source.ID, 5, 0, msgRewindMarker(1)), lines[2], lines[3])
	latest := list()
	entry := func(rows []any, i int) string { return rows[i].(map[string]any)["entryId"].(string) }
	if len(latest) != 2 || entry(old, 0) != entry(latest, 0) || entry(old, 1) == entry(latest, 1) {
		t.Fatal(old, latest)
	}
	for _, id := range []string{"", entry(old, 1), "missing"} {
		if _, err := b.Branch(t.Context(), source, "fork", id); err == nil {
			t.Fatal("accepted stale entry", id)
		}
	}
	for _, state := range []*SessionState{{Busy: true}, {AwaitingInput: true}, {compact: &manualCompact{}}, {historyWrite: true}, {loading: 1}} {
		state.Cwd = source.Cwd
		b.sessions[source.ID] = state
		if _, err := b.Branch(t.Context(), source, "clone", ""); !errors.Is(err, protocol.ErrBusy) {
			t.Fatal(err)
		}
	}
	if w.last() != nil {
		t.Fatal("invalid request reached the agent")
	}
}

func TestBranchLocatorBindsEveryChunkOfOnePrompt(t *testing.T) {
	home := t.TempDir()
	b, w := historyBridge(t, home)
	source := protocol.HistorySource{ID: "sess-1", Cwd: "/ws"}
	chunk := func(n int64, text string, index int) string {
		return histEnvelope(source.ID, n, n, msgUserChunkMeta(text, map[string]any{"promptIndex": index}))
	}
	lines := []string{chunk(1, "part one", 0), chunk(2, "part two", 0), chunk(3, "next prompt", 1)}
	identities := func() [2]string {
		t.Helper()
		writeSessionFile(t, home, source.Cwd, source.ID, lines)
		view, err := b.nativeTimeline(source)
		if err != nil || len(view.promptStarts) != 2 {
			t.Fatal(view, err)
		}
		return [2]string{view.branchEntryID(source.ID, source.Cwd, 0), view.branchEntryID(source.ID, source.Cwd, 1)}
	}
	before := identities()
	lines[1] = chunk(2, "changed continuation", 0)
	after := identities()
	if before[0] == after[0] || before[1] != after[1] {
		t.Fatal("changed continuation must invalidate exactly its own prompt", before, after)
	}
	page, err := b.localUpdatesPage(source.ID, source.Cwd, SessionUpdatesOpts{Offset: int64Ptr(1)})
	if err != nil || len(page.Updates) != 2 || page.Updates[0].(map[string]any)["branchEntryId"] != after[0] || page.Updates[1].(map[string]any)["branchEntryId"] != after[1] {
		t.Fatal("page starting within a prompt lost its native anchor", page, err)
	}
	if _, err := b.Branch(t.Context(), source, "fork", before[0]); !errors.Is(err, protocol.ErrConflict) || w.last() != nil {
		t.Fatal("stale prompt reached the agent", err)
	}
}

func TestBranchAndRewindRejectAliasedSessionFiles(t *testing.T) {
	for _, link := range []struct {
		name string
		make func(string, string) error
	}{{"symlink", os.Symlink}, {"hardlink", os.Link}} {
		t.Run(link.name, func(t *testing.T) {
			home := t.TempDir()
			b, w := historyBridge(t, home)
			source := protocol.HistorySource{ID: "sess-1", Cwd: t.TempDir()}
			origin := writeSessionFile(t, home, source.Cwd, "another", []string{histEnvelope(source.ID, 1, 1, msgUserChunk("same"))})
			path := sessionUpdatesFile(home, source.Cwd, source.ID)
			if err := os.Mkdir(filepath.Dir(path), 0700); err != nil {
				t.Fatal(err)
			}
			if err := link.make(origin, path); err != nil {
				t.Fatal(err)
			}
			if _, err := b.Branch(t.Context(), source, "list", ""); !errors.Is(err, protocol.ErrConflict) {
				t.Error("accepted another session's timeline", err)
			}
			points := filepath.Join(filepath.Dir(origin), "rewind_points.jsonl")
			if err := os.WriteFile(points, []byte(`{"prompt_index":0,"file_snapshots":{"file":{"content":"before"}}}`), 0600); err != nil {
				t.Fatal(err)
			}
			if err := link.make(points, filepath.Join(filepath.Dir(path), "rewind_points.jsonl")); err != nil {
				t.Fatal(err)
			}
			plan, err := b.readRewindPlan(source, 0)
			if plan != nil {
				plan.root.Close()
			}
			if !errors.Is(err, protocol.ErrConflict) || w.last() != nil {
				t.Fatal("accepted another session's file snapshots", err)
			}
			b.sessions[source.ID].Cwd = source.Cwd
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			for _, opts := range []SessionUpdatesOpts{{}, {Detail: DetailMeta}, {Detail: DetailLite}, {Stream: true}} {
				if _, err := b.SessionUpdates(ctx, source.ID, source.Cwd, opts); !errors.Is(err, protocol.ErrConflict) || w.last() != nil {
					t.Errorf("shared timeline read or forwarded with %+v: %v", opts, err)
				}
			}
			if _, _, err := scanTaskCensus(path); err == nil {
				t.Error("task badge accepted a shared timeline")
			}
			if _, err := b.SessionStats(t.Context(), source.Cwd, source.ID); err == nil {
				t.Error("stats accepted a shared timeline")
			}
			if _, err := b.ForkSession(ctx, source.ID, nil); !errors.Is(err, protocol.ErrConflict) || w.last() != nil {
				t.Fatal("legacy fork ignored unsafe local history", err)
			}
			if _, err := b.RewindExecute(ctx, source.ID, 0, capri.ConversationOnly); !errors.Is(err, protocol.ErrConflict) || w.last() != nil {
				t.Fatal("legacy rewind accepted shared history", err)
			}
			if _, err := b.RewindPoints(ctx, source.ID); !errors.Is(err, protocol.ErrConflict) || w.last() != nil {
				t.Error("legacy rewind points accepted shared history", err)
			}
			req := capri.WorktreeResumeRequest{SessionID: source.ID, SourceCwd: source.Cwd}
			if _, err := b.ResumeWorktree(ctx, req); !errors.Is(err, protocol.ErrConflict) || w.last() != nil {
				t.Error("worktree resume accepted shared history", err)
			}
		})
	}
}

func TestBranchAnchorRequiresAnUnambiguousNativeOrder(t *testing.T) {
	home := t.TempDir()
	b, _ := historyBridge(t, home)
	source := protocol.HistorySource{ID: "sess-1", Cwd: "/ws"}
	for _, ts := range []int64{0, 2} {
		writeSessionFile(t, home, source.Cwd, source.ID, []string{
			histEnvelope(source.ID, 1, 1, msgUserChunk("same")),
			histEnvelope(source.ID, 2, 3, msgAgentChunk("reply 1")),
			histEnvelope(source.ID, 3, ts, msgUserChunk("same")),
			histEnvelope(source.ID, 4, 4, msgAgentChunk("reply 2")),
		})
		page, err := b.localUpdatesPage(source.ID, source.Cwd, SessionUpdatesOpts{})
		if err != nil || len(page.Updates) < 3 {
			t.Fatal(page, err)
		}
		for _, raw := range page.Updates {
			if raw.(map[string]any)["branchEntryId"] != nil {
				t.Fatal("ambiguous displayed history should use the picker", raw)
			}
		}
		list, err := b.Branch(t.Context(), source, "list", "")
		if err != nil || len(list.Data["messages"].([]any)) != 2 {
			t.Fatal(list, err)
		}
	}
	turn := histEnvelope(source.ID, 2, 3, msgUserChunk("later"))
	for _, lines := range [][]string{{"bad record", turn}, {turn, `{"params":`}} {
		writeSessionFile(t, home, source.Cwd, source.ID, lines)
		if _, err := b.nativeTimeline(source); !errors.Is(err, protocol.ErrConflict) {
			t.Fatal("accepted a damaged native timeline", err)
		}
		if page, err := b.localUpdatesPage(source.ID, source.Cwd, SessionUpdatesOpts{}); err != nil || len(page.Updates) != 1 {
			t.Fatal("live replay lost a readable record", err)
		}
	}
}

func TestRewindPointsCoverSnapshotsInLaterTurns(t *testing.T) {
	home := t.TempDir()
	b, w := historyBridge(t, home)
	var lines []string
	var rows []any
	for i := range 4 {
		lines = append(lines, histEnvelope("sess-1", int64(i*2), 0, msgUserChunk("same")), histEnvelope("sess-1", int64(i*2+1), 0, msgAgentChunk("reply")))
		rows = append(rows, map[string]any{"index": i, "has_file_changes": i == 2})
	}
	writeSessionFile(t, home, "/ws", "sess-1", lines)
	var result capri.RewindResult
	done := make(chan error, 1)
	go func() {
		var err error
		result, err = b.Rewind(t.Context(), capri.RewindRequest{Action: "list", Target: capri.Target{SessionID: "sess-1", Cwd: "/ws"}})
		done <- err
	}()
	resolveNext(t, b, w, map[string]any{"points": rows})
	if err := <-done; err != nil || len(result.Points) != 4 {
		t.Fatal(result, err)
	}
	for i, p := range result.Points {
		if p.HasFileChanges != (i <= 2) || p.EntryID == "" {
			t.Fatal(result.Points)
		}
	}
}

func TestRewindRejectsUnconfirmedOrMismatchedReceipt(t *testing.T) {
	b, w := readyBridge()
	source := protocol.HistorySource{ID: "s1", Cwd: "/ws"}
	point := capri.RewindPoint{Index: 1}
	req := capri.RewindRequest{Action: "execute", Mode: capri.ConversationOnly}
	if _, _, err := b.applyRewind(t.Context(), source, point, req, false); !errors.Is(err, protocol.ErrInvalid) || w.last() != nil {
		t.Fatal(err)
	}
	req.Confirmed = true
	events, closeEvents := b.Subscribe()
	defer closeEvents()
	for _, reply := range []map[string]any{
		{"result": map[string]any{"success": false, "mode": req.Mode, "targetPromptIndex": 1}},
		{"success": false, "result": map[string]any{"success": true, "mode": req.Mode, "targetPromptIndex": 1}},
		{"success": true, "mode": req.Mode, "targetPromptIndex": 0},
		{"success": true, "mode": "all", "targetPromptIndex": 1},
		{"success": true, "mode": req.Mode, "targetPromptIndex": 1, "error": "declined"},
		{"success": true, "mode": req.Mode, "targetPromptIndex": 1.5},
	} {
		done := make(chan error, 1)
		go func() { _, _, err := b.applyRewind(t.Context(), source, point, req, false); done <- err }()
		resolveNext(t, b, w, reply)
		if err := <-done; !errors.Is(err, protocol.ErrConflict) || len(events) != 0 {
			t.Fatal(err, reply)
		}
	}
}

func TestRewindFilesContainmentAndRecheck(t *testing.T) {
	home, cwd := t.TempDir(), filepath.Join(t.TempDir(), "repo")
	cmd := exec.Command("git", "init", "-q", cwd)
	cmd.Env = []string{"HOME=" + home, "PATH=/usr/bin:/bin", "GIT_CONFIG_NOSYSTEM=1"}
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatal(err, string(output))
	}
	b, w := historyBridge(t, home)
	source := protocol.HistorySource{ID: "sess-1", Cwd: cwd}
	log := writeSessionFile(t, home, cwd, source.ID, []string{histEnvelope(source.ID, 1, 1, msgUserChunk("first"))})
	write := func(path string, data []byte) {
		t.Helper()
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	snapshot := func(name string, content any) {
		t.Helper()
		row, err := json.Marshal(map[string]any{"prompt_index": 0, "file_snapshots": map[string]any{name: map[string]any{"path": name, "content": content}}})
		if err != nil {
			t.Fatal(err)
		}
		write(filepath.Join(filepath.Dir(log), "rewind_points.jsonl"), row)
	}
	outside := filepath.Join(home, "outside")
	write(outside, []byte("keep"))
	if err := os.Symlink(home, filepath.Join(cwd, "symlink")); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(outside, filepath.Join(cwd, "hardlink")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"", outside, "../outside", "symlink/outside", "hardlink", ".git/HEAD", "x/../outside"} {
		snapshot(name, nil)
		if plan, err := b.readRewindPlan(source, 0); err == nil {
			plan.root.Close()
			t.Fatal("accepted unsafe file", name)
		}
	}
	file := filepath.Join(cwd, "file")
	// A later edit can be the only snapshot. A binary replacement is an
	// external edit even if native text I/O classifies the path as missing.
	write(file, []byte{0xff, 0})
	write(filepath.Join(filepath.Dir(log), "rewind_points.jsonl"), []byte(`{"prompt_index":1,"file_snapshots":{"file":{"content":"before"}},"after_snapshots":{"file":{"content":null}}}`))
	plan, err := b.readRewindPlan(source, 0)
	if err != nil {
		t.Fatal(err)
	}
	var checked capri.RewindResult
	err = plan.preview(map[string]any{"clean_files": []any{"file"}, "reverted_files": []any{}, "conflicts": []any{}}, "p", &checked)
	plan.root.Close()
	if err != nil || len(checked.Conflicts) != 1 || checked.Conflicts[0].ConflictType != "unverified" || len(checked.CleanFiles) != 0 {
		t.Fatal(checked, err)
	}
	write(file, []byte("external"))
	snapshot("file", nil)
	point := capri.RewindPoint{Index: 0, EntryID: "first", HasFileChanges: true}
	req := capri.RewindRequest{Action: "preview", Mode: capri.FilesOnly}
	preview := map[string]any{"success": false, "target_prompt_index": 0, "mode": req.Mode, "reverted_files": []any{}, "clean_files": []any{},
		"conflicts": []any{map[string]any{"path": "file", "conflict_type": "modified_externally"}}}
	apply := func(receipt map[string]any) (capri.RewindResult, error) {
		t.Helper()
		var result capri.RewindResult
		done := make(chan error, 1)
		go func() {
			var err error
			result, _, err = b.applyRewind(t.Context(), source, point, req, false)
			done <- err
		}()
		resolveNext(t, b, w, preview)
		if receipt != nil {
			resolveNext(t, b, w, receipt)
		}
		err := <-done
		return result, err
	}
	result, err := apply(nil)
	if err != nil || len(result.Conflicts) != 1 || result.PreviewID == "" {
		t.Fatal(result, err)
	}
	// An editor can replace a file by renaming a temporary copy over it.
	// The old preview must not authorize deleting the new file, even when
	// the bytes and the native conflict classification are identical.
	if err := os.Rename(file, file+"-original"); err != nil {
		t.Fatal(err)
	}
	write(file, []byte("external"))
	replacement, err := apply(nil)
	if err != nil || replacement.PreviewID == result.PreviewID {
		t.Fatal("same-content replacement reused the original preview", err)
	}
	if err := os.Rename(file, file+"-replacement"); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(file+"-original", file); err != nil {
		t.Fatal(err)
	}
	req.Action, req.PreviewID, req.Confirmed = "execute", result.PreviewID, true
	if _, err := apply(nil); !errors.Is(err, protocol.ErrConflict) {
		t.Fatal("unconfirmed conflict", err)
	}
	req.ConfirmConflicts = true
	write(file, []byte("another edit"))
	if _, err := apply(nil); !errors.Is(err, protocol.ErrConflict) {
		t.Fatal("accepted stale preview", err)
	}
	write(file, []byte("external"))
	if err := os.Rename(cwd, cwd+"-old"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(cwd, 0700); err != nil {
		t.Fatal(err)
	}
	write(file, []byte("external"))
	if _, err := apply(nil); !errors.Is(err, protocol.ErrConflict) {
		t.Fatal("accepted a replacement workspace even though its files matched", err)
	}
	if err := os.Rename(cwd, cwd+"-replacement"); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(cwd+"-old", cwd); err != nil {
		t.Fatal(err)
	}
	events, unsubscribe := b.Subscribe()
	defer unsubscribe()
	for _, reverted := range [][]any{{"file"}, {}} {
		result, err := apply(map[string]any{"success": true, "target_prompt_index": 0, "mode": req.Mode, "reverted_files": reverted})
		if err != nil || result.Warning == "" || len(result.RevertedFiles) != 0 {
			t.Fatal("false delete receipt", result, err)
		}
	}
	for len(events) > 0 {
		if ev := <-events; ev["type"] == "session_rewound" {
			t.Fatal(ev)
		}
	}
	if data, err := os.ReadFile(outside); err != nil || string(data) != "keep" {
		t.Fatal(err)
	}
}
