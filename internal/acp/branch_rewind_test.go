package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
	list := func() []capri.BranchMessage {
		writeSessionFile(t, home, source.Cwd, source.ID, lines)
		result, err := b.Branch(t.Context(), source, "list", "")
		if err != nil {
			t.Fatal(err)
		}
		return result.Data.Messages
	}
	old := list()
	lines = append(lines, histEnvelope(source.ID, 5, 0, msgRewindMarker(1)), lines[2], lines[3])
	latest := list()
	if len(latest) != 2 || old[0].EntryID != latest[0].EntryID || old[1].EntryID == latest[1].EntryID {
		t.Fatal(old, latest)
	}
	for _, id := range []string{"", old[1].EntryID, "missing"} {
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
			if _, err := b.Branch(ctx, source, "clone", ""); !errors.Is(err, protocol.ErrConflict) || w.last() != nil {
				t.Fatal("clone ignored unsafe local history", err)
			}
			for _, action := range []string{"list", "execute"} {
				req := capri.RewindRequest{Action: action, Target: capri.Target{SessionID: source.ID, Cwd: source.Cwd}}
				if _, err := b.Rewind(ctx, req); !errors.Is(err, protocol.ErrConflict) || w.last() != nil {
					t.Fatal("rewind accepted shared history", action, err)
				}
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
		if err != nil || len(list.Data.Messages) != 2 {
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
	if _, err := b.applyRewind(t.Context(), source, point, req); !errors.Is(err, protocol.ErrInvalid) || w.last() != nil {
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
		go func() { _, err := b.applyRewind(t.Context(), source, point, req); done <- err }()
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
			result, err = b.applyRewind(t.Context(), source, point, req)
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

func TestRewindRestoresUnloadedSession(t *testing.T) {
	home := t.TempDir()
	b, w := historyBridge(t, home)
	cwd := "/ws"
	const id = "sess-1"
	writeSessionFile(t, home, cwd, id, []string{
		histEnvelope(id, 1, 1000, msgUserChunk("first")),
		histEnvelope(id, 2, 1001, msgAgentChunk("reply")),
	})
	b.mu.Lock()
	b.sessions[id].unloaded = true
	b.mu.Unlock()

	var result capri.RewindResult
	done := make(chan error, 1)
	go func() {
		var err error
		result, err = b.Rewind(t.Context(), capri.RewindRequest{
			Action: capri.RewindActionList,
			Target: capri.Target{SessionID: id, Cwd: cwd},
		})
		done <- err
	}()
	// ensureResident sends session/load first, then rewindPoints sends _x.ai/rewind/points.
	resolveNext(t, b, w, map[string]any{"sessionId": id})
	resolveNext(t, b, w, map[string]any{
		"points": []any{map[string]any{"index": 0, "has_file_changes": false}},
	})
	if err := <-done; err != nil {
		t.Fatalf("Rewind on unloaded session failed: %v", err)
	}
	if b.SessionUnloaded(id) {
		t.Fatal("expected session to become resident after Rewind restore")
	}
	if len(result.Points) != 1 || result.Points[0].EntryID == "" {
		t.Fatalf("unexpected rewind points: %+v", result.Points)
	}
}

func TestRewindUnloadedRejectsAliasedSessionWithoutWakingAgent(t *testing.T) {
	home := t.TempDir()
	b, w := historyBridge(t, home)
	cwd := t.TempDir()
	const id = "sess-1"
	origin := writeSessionFile(t, home, cwd, "another", []string{histEnvelope(id, 1, 1000, msgUserChunk("first"))})
	target := sessionUpdatesFile(home, cwd, id)
	if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(origin, target); err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	b.sessions[id].Cwd = cwd
	b.sessions[id].unloaded = true
	b.mu.Unlock()

	if _, err := b.Rewind(t.Context(), capri.RewindRequest{
		Action: capri.RewindActionList,
		Target: capri.Target{SessionID: id, Cwd: cwd},
	}); !errors.Is(err, protocol.ErrConflict) || w.last() != nil {
		t.Fatalf("expected ErrConflict with no agent calls, got err=%v last=%v", err, w.last())
	}
}

func TestRewindSkipsLeadingUnmarkedShellBeforePromptZero(t *testing.T) {
	home := t.TempDir()
	b, w := historyBridge(t, home)
	const id = "sess-1"
	const cwd = "/ws"

	shellChunk := func(cmd string) map[string]any {
		return map[string]any{
			"sessionUpdate": "user_message_chunk",
			"content": map[string]any{
				"type":  "text",
				"text":  cmd,
				"_meta": map[string]any{"bash_command": cmd},
			},
			"_meta": map[string]any{"modelId": "offline"},
		}
	}
	listWith := func(lines []string, nativePoints []any) ([]capri.RewindPoint, error) {
		t.Helper()
		writeSessionFile(t, home, cwd, id, lines)
		var res capri.RewindResult
		done := make(chan error, 1)
		go func() {
			var err error
			res, err = b.Rewind(t.Context(), capri.RewindRequest{
				Action: capri.RewindActionList,
				Target: capri.Target{SessionID: id, Cwd: cwd},
			})
			done <- err
		}()
		resolveNext(t, b, w, map[string]any{"rewind_points": nativePoints})
		return res.Points, <-done
	}

	// Suite A sequence: direct !shell command (no promptIndex), Turn 0 (file edit),
	// direct !shell command between turns, Turn 1 (cancelled), /compact markers.
	base := []string{
		histEnvelope(id, 1, 1000, shellChunk("echo CAPRI_GROK_SHELL_VERIFIED")),
		histEnvelope(id, 2, 1001, map[string]any{"sessionUpdate": "turn_completed", "stop_reason": "end_turn"}),
		histEnvelope(id, 3, 1010, msgUserChunkMeta("Edit src/math.ts", map[string]any{"promptIndex": 0})),
		histEnvelope(id, 4, 1011, msgAgentChunk("edited")),
		histEnvelope(id, 5, 1012, map[string]any{"sessionUpdate": "turn_completed", "stop_reason": "end_turn"}),
		histEnvelope(id, 6, 1020, shellChunk("echo BETWEEN")),
		histEnvelope(id, 7, 1030, msgUserChunkMeta("Write an essay", map[string]any{"promptIndex": 1})),
		histEnvelope(id, 8, 1031, msgAgentChunk("partial")),
		histEnvelope(id, 9, 1032, map[string]any{"sessionUpdate": "turn_completed", "stop_reason": "cancelled"}),
		histEnvelope(id, 10, 1040, map[string]any{"sessionUpdate": "compaction_checkpoint"}),
		histEnvelope(id, 11, 1041, map[string]any{"sessionUpdate": "auto_compact_completed"}),
	}
	twoNative := []any{
		map[string]any{"prompt_index": 0, "has_file_changes": true, "prompt_preview": "Edit src/math.ts"},
		map[string]any{"prompt_index": 1, "has_file_changes": false, "prompt_preview": "Write an essay"},
	}

	pts, err := listWith(base, twoNative)
	if err != nil || len(pts) != 2 {
		t.Fatalf("list after leading !shell failed: pts=%+v err=%v", pts, err)
	}
	if !pts[0].HasFileChanges || pts[1].HasFileChanges || pts[0].EntryID == "" || pts[1].EntryID == "" || pts[0].EntryID == pts[1].EntryID {
		t.Fatalf("unexpected rewind points: %+v", pts)
	}

	// Mutating the leading !shell record must still invalidate the revision digest.
	editedShell := append([]string(nil), base...)
	editedShell[0] = histEnvelope(id, 1, 1000, shellChunk("echo CHANGED"))
	pts2, err := listWith(editedShell, twoNative)
	if err != nil || len(pts2) != 2 || pts2[0].EntryID == pts[0].EntryID || pts2[1].EntryID == pts[1].EntryID {
		t.Fatalf("changing leading !shell must invalidate EntryIDs: before=%+v after=%+v err=%v", pts, pts2, err)
	}

	// After rewinding to target_prompt_index=1, rewind_marker must cut Turn 1
	// and keep Turn 0 (promptIndex=0) despite the leading unmarked !shell.
	afterRewind := append(append([]string(nil), base...),
		histEnvelope(id, 12, 1050, msgRewindMarker(1)),
	)
	oneNative := []any{twoNative[0]}
	kept, err := listWith(afterRewind, oneNative)
	if err != nil || len(kept) != 1 || kept[0].Index != 0 || kept[0].EntryID == "" {
		t.Fatalf("list after rewind_marker(1) with leading !shell failed: kept=%+v err=%v", kept, err)
	}

	// Appending a new promptIndex=1 after rewind_marker(1) must produce a fresh EntryID.
	afterFollowUp := append(append([]string(nil), afterRewind...),
		histEnvelope(id, 13, 1060, msgUserChunkMeta("Write an essay", map[string]any{"promptIndex": 1})),
	)
	reborn, err := listWith(afterFollowUp, twoNative)
	if err != nil || len(reborn) != 2 || reborn[1].EntryID == pts[1].EntryID {
		t.Fatalf("post-rewind promptIndex=1 must get a fresh EntryID: before=%+v after=%+v err=%v", pts, reborn, err)
	}

	// Safety invariant: even when total user_message_chunk count (1 !shell + 1 prompt)
	// equals len(nativePoints) == 2, a missing promptIndex=1 on disk must fail ErrConflict.
	missingTurn1 := base[:5]
	if _, err := listWith(missingTurn1, twoNative); !errors.Is(err, protocol.ErrConflict) {
		t.Fatalf("expected ErrConflict when promptIndex=1 is missing on disk, got %v", err)
	}

	// Safety invariant: a promptIndex gap (0 -> 2) must fail ErrConflict.
	gapped := []string{
		histEnvelope(id, 1, 1000, shellChunk("echo CAPRI_GROK_SHELL_VERIFIED")),
		histEnvelope(id, 2, 1010, msgUserChunkMeta("P0", map[string]any{"promptIndex": 0})),
		histEnvelope(id, 3, 1020, msgUserChunkMeta("P2", map[string]any{"promptIndex": 2})),
	}
	if _, err := listWith(gapped, twoNative); !errors.Is(err, protocol.ErrConflict) {
		t.Fatalf("expected ErrConflict for promptIndex gap, got %v", err)
	}
}

func TestRewindListWaitsForColdRestoreAndAllowsConcurrentExtensionUsers(t *testing.T) {
	home := t.TempDir()
	b, w := historyBridge(t, home)
	const id = "sess-1"
	const cwd = "/ws"
	writeSessionFile(t, home, cwd, id, []string{
		histEnvelope(id, 1, 1000, msgUserChunkMeta("first", map[string]any{"promptIndex": 0})),
		histEnvelope(id, 2, 1001, msgAgentChunk("reply")),
	})
	b.mu.Lock()
	b.sessions[id].unloaded = true
	b.mu.Unlock()

	// Simulate a post-/clone session-switch background read (e.g. catalogChanges
	// or MCPList) holding ReserveSessionAction while restoring the unloaded actor.
	extDone := make(chan func(), 1)
	extErr := make(chan error, 1)
	go func() {
		release, err := b.ReserveSessionAction(t.Context(), id, cwd)
		if err != nil {
			extErr <- err
			return
		}
		extDone <- release
	}()
	// Wait until ReserveSessionAction has entered session/load (s.restoring != nil, s.loading > 0).
	deadline := time.Now().Add(2 * time.Second)
	for {
		b.mu.Lock()
		inRestore := b.sessions[id].restoring != nil && b.sessions[id].loading > 0 && b.sessions[id].extensionUsers > 0
		b.mu.Unlock()
		if inRestore {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("ReserveSessionAction did not enter cold restore")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Call Rewind(list) while the cold restore is STILL in flight.
	var listRes capri.RewindResult
	listDone := make(chan error, 1)
	go func() {
		var err error
		listRes, err = b.Rewind(t.Context(), capri.RewindRequest{
			Action: capri.RewindActionList,
			Target: capri.Target{SessionID: id, Cwd: cwd},
		})
		listDone <- err
	}()
	// Give Rewind(list) a moment to park on s.restoring rather than rejecting with ErrBusy.
	time.Sleep(25 * time.Millisecond)
	select {
	case err := <-listDone:
		t.Fatalf("Rewind(list) returned early during cold restore: %v", err)
	default:
	}

	// Complete session/load; ReserveSessionAction still holds extensionUsers == 1.
	resolveNext(t, b, w, map[string]any{"sessionId": id})
	var releaseExt func()
	select {
	case err := <-extErr:
		t.Fatalf("ReserveSessionAction failed: %v", err)
	case releaseExt = <-extDone:
	}

	// Rewind(list) proceeds even while extensionUsers == 1.
	resolveNext(t, b, w, map[string]any{
		"rewind_points": []any{map[string]any{"prompt_index": 0, "has_file_changes": false, "prompt_preview": "first"}},
	})
	if err := <-listDone; err != nil || len(listRes.Points) != 1 || listRes.Points[0].EntryID == "" {
		releaseExt()
		t.Fatalf("Rewind(list) during cold restore / extensionUsers failed: res=%+v err=%v", listRes, err)
	}

	// Mutating Rewind(execute) must still reject while extensionUsers > 0.
	if _, err := b.Rewind(t.Context(), capri.RewindRequest{
		Action:    capri.RewindActionExecute,
		Mode:      capri.ConversationOnly,
		EntryID:   listRes.Points[0].EntryID,
		Confirmed: true,
		Target:    capri.Target{SessionID: id, Cwd: cwd},
	}); !errors.Is(err, protocol.ErrBusy) {
		releaseExt()
		t.Fatalf("Rewind(execute) with active extensionUsers = %v, want ErrBusy", err)
	}
	releaseExt()

	// Real running turn must still reject Rewind(list) with ErrBusy.
	b.mu.Lock()
	b.sessions[id].Busy = true
	b.mu.Unlock()
	if _, err := b.Rewind(t.Context(), capri.RewindRequest{
		Action: capri.RewindActionList,
		Target: capri.Target{SessionID: id, Cwd: cwd},
	}); !errors.Is(err, protocol.ErrBusy) {
		t.Fatalf("Rewind(list) while Busy = %v, want ErrBusy", err)
	}
}

func TestGrokNativeRewindAfterDirectShellCancelCompactClone(t *testing.T) {
	t.Setenv("ACP_INIT_CLIENT_IDENTIFIER", "")
	bin := os.Getenv("CAPRI_TEST_GROK_BIN")
	if bin == "" {
		t.Skip("set CAPRI_TEST_GROK_BIN to run the isolated native test")
	}
	if !filepath.IsAbs(bin) {
		t.Fatal("expected an absolute binary path")
	}
	dir := t.TempDir()
	home, cwd := filepath.Join(dir, ".grok"), filepath.Join(dir, "repo")
	srcDir := filepath.Join(cwd, "src")
	for _, path := range []string{home, cwd, srcDir} {
		if err := os.MkdirAll(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	mathFile := filepath.Join(srcDir, "math.ts")
	const origMath = "export const add = (a: number, b: number) => a + b;\n"
	const editedMath = "export const add = (a: number, b: number) => a + b;\nexport const sub = (a: number, b: number) => a - b;\n"
	if err := os.WriteFile(mathFile, []byte(origMath), 0600); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"init", "-q"}, {"add", "src/math.ts"}, {"-c", "user.name=offline", "-c", "user.email=test@example.org", "commit", "-qm", "base"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = cwd
		cmd.Env = []string{"HOME=" + dir, "PATH=/usr/bin:/bin", "GIT_CONFIG_NOSYSTEM=1"}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatal(err, string(out))
		}
	}

	var phase atomic.Int32 // 1 = edit math.ts, 2 = slow cancel turn, 3 = compact
	slowStarted := make(chan struct{}, 1)
	slowRelease := make(chan struct{})
	var cancelOnce sync.Once
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		var req struct {
			Tools    []json.RawMessage `json:"tools"`
			Messages []struct {
				Role string `json:"role"`
			} `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		switch phase.Load() {
		case 1:
			if len(req.Tools) > 0 && len(req.Messages) > 0 && req.Messages[len(req.Messages)-1].Role == "user" {
				args, _ := json.Marshal(map[string]string{"file_path": mathFile, "content": editedMath})
				fmt.Fprintf(w, `data: {"id":"fixture","object":"chat.completion.chunk","created":1700000000,"model":"offline","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"edit_1","type":"function","function":{"name":"write","arguments":%q}}]},"finish_reason":null}]}`+"\n\n", args)
				fmt.Fprint(w, `data: {"id":"fixture","object":"chat.completion.chunk","created":1700000000,"model":"offline","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`+"\n\ndata: [DONE]\n\n")
				return
			}
			fmt.Fprint(w, `data: {"id":"fixture","object":"chat.completion.chunk","created":1700000000,"model":"offline","choices":[{"index":0,"delta":{"role":"assistant","content":"Added sub() to src/math.ts."},"finish_reason":null}]}`+"\n\n")
			fmt.Fprint(w, `data: {"id":"fixture","object":"chat.completion.chunk","created":1700000000,"model":"offline","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
		case 2:
			fmt.Fprint(w, `data: {"id":"fixture","object":"chat.completion.chunk","created":1700000000,"model":"offline","choices":[{"index":0,"delta":{"role":"assistant","content":"Compilers transform source code... "},"finish_reason":null}]}`+"\n\n")
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			select {
			case slowStarted <- struct{}{}:
			default:
			}
			select {
			case <-slowRelease:
			case <-r.Context().Done():
			}
		default:
			text := "Summary: " + strings.Repeat("Edited src/math.ts and started an essay. ", 18)
			fmt.Fprintf(w, "data: {\"id\":\"fixture\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,\"model\":\"offline\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":%q},\"finish_reason\":null}]}\n\n", text)
			fmt.Fprint(w, `data: {"id":"fixture","object":"chat.completion.chunk","created":1700000000,"model":"offline","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
		}
	}))
	defer model.Close()

	cfg := nativeGrokConfig(t, dir, model.URL)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	b := NewBridge(cfg)
	defer b.Shutdown()
	id, err := b.CreateSession(ctx, SessionConfig{Cwd: cwd})
	if err != nil {
		t.Fatal(err)
	}
	events, unsubscribe := b.Subscribe()
	defer unsubscribe()

	runTurn := func(blocks []ContentBlock, wantStop string, approve bool, cancelOnStream bool) {
		t.Helper()
		done := make(chan error, 1)
		go func() {
			stop, _, err := b.PromptWithOpts(ctx, id, blocks, PromptOpts{})
			if err == nil && stop != wantStop {
				err = fmt.Errorf("stop = %q, want %q", stop, wantStop)
			}
			done <- err
		}()
		for {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
				return
			case <-slowStarted:
				if cancelOnStream {
					cancelOnce.Do(func() {
						time.Sleep(150 * time.Millisecond)
						b.Cancel(id)
						close(slowRelease)
					})
				}
			case ev := <-events:
				if ev["type"] != "client_request" || !approve {
					continue
				}
				if err := b.RespondInteraction(capri.ClientResponse{
					RequestID: ev["requestId"].(string), SessionID: ev["sessionId"].(string),
					InteractionKind: ev["interactionKind"].(string), ReceivedAt: ev["receivedAt"].(int64),
					Result: map[string]any{"outcome": "accepted", "optionId": "allow-once"},
				}); err != nil {
					t.Fatal(err)
				}
			}
		}
	}

	// 1. Direct user shell command (!echo CAPRI_GROK_SHELL_VERIFIED)
	runTurn([]ContentBlock{{
		"type":  "text",
		"text":  "echo CAPRI_GROK_SHELL_VERIFIED",
		"_meta": map[string]any{"bash_command": "echo CAPRI_GROK_SHELL_VERIFIED"},
	}}, "end_turn", true, false)

	// 2. Turn 1: Edit src/math.ts
	phase.Store(1)
	runTurn([]ContentBlock{{"type": "text", "text": "Edit src/math.ts to add sub()"}}, "end_turn", true, false)
	if got, err := os.ReadFile(mathFile); err != nil || string(got) != editedMath {
		t.Fatalf("math.ts not edited: got=%q err=%v", got, err)
	}

	// 3. Cancelled streaming turn
	phase.Store(2)
	runTurn([]ContentBlock{{"type": "text", "text": "Write a 40-line essay about compilers"}}, "cancelled", false, true)

	// 4. /compact
	phase.Store(3)
	if _, err := b.CompactSession(ctx, id, ""); err != nil {
		t.Fatalf("CompactSession: %v", err)
	}

	// 5. /clone + deferred local resume (unloaded=true)
	source := protocol.HistorySource{ID: id, NativeID: id, Cwd: cwd}
	cloned, err := b.Branch(ctx, source, capri.BranchActionClone, "")
	if err != nil || cloned.Session == nil {
		t.Fatalf("Branch(clone): res=%+v err=%v", cloned, err)
	}
	cloneID := cloned.Session.ID
	if _, err := b.ResumeSession(ctx, cloneID, cwd); err != nil {
		t.Fatalf("ResumeSession(clone): %v", err)
	}

	// Immediately race a background CommandCatalog (cold restore) with Rewind(list) on the clone.
	cmdDone := make(chan error, 1)
	go func() {
		_, err := b.CommandCatalog(ctx, cloneID, false)
		cmdDone <- err
	}()
	cloneList, err := b.Rewind(ctx, capri.RewindRequest{
		Action: capri.RewindActionList,
		Target: capri.Target{SessionID: cloneID, Cwd: cwd},
	})
	if err != nil || len(cloneList.Points) != 2 {
		t.Fatalf("Rewind(list) on cloned session: res=%+v err=%v", cloneList, err)
	}
	<-cmdDone

	// Execute conversation_only rewind on the clone to index 1 (undo cancelled turn),
	// then list again to confirm promptIndex 0 survives despite leading !shell.
	if _, err := b.Rewind(ctx, capri.RewindRequest{
		Action:    capri.RewindActionExecute,
		Mode:      capri.ConversationOnly,
		EntryID:   cloneList.Points[1].EntryID,
		Confirmed: true,
		Target:    capri.Target{SessionID: cloneID, Cwd: cwd},
	}); err != nil {
		t.Fatalf("Rewind(execute, 1) on clone: %v", err)
	}
	// Wait briefly for Grok's async rewind_marker flush, then list again.
	var afterCloneRewind capri.RewindResult
	deadline := time.Now().Add(3 * time.Second)
	for {
		afterCloneRewind, err = b.Rewind(ctx, capri.RewindRequest{
			Action: capri.RewindActionList,
			Target: capri.Target{SessionID: cloneID, Cwd: cwd},
		})
		if err == nil && len(afterCloneRewind.Points) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Rewind(list) on clone after rewind(1): res=%+v err=%v", afterCloneRewind, err)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Rewind on the main session (list -> preview -> execute all to index 0).
	mainList, err := b.Rewind(ctx, capri.RewindRequest{
		Action: capri.RewindActionList,
		Target: capri.Target{SessionID: id, Cwd: cwd},
	})
	if err != nil || len(mainList.Points) != 2 || !mainList.Points[0].HasFileChanges {
		t.Fatalf("Rewind(list) on main session: res=%+v err=%v", mainList, err)
	}
	preview, err := b.Rewind(ctx, capri.RewindRequest{
		Action:  capri.RewindActionPreview,
		Mode:    capri.ConversationAndFiles,
		EntryID: mainList.Points[0].EntryID,
		Target:  capri.Target{SessionID: id, Cwd: cwd},
	})
	if err != nil || preview.PreviewID == "" {
		t.Fatalf("Rewind(preview, 0) on main: res=%+v err=%v", preview, err)
	}
	applied, err := b.Rewind(ctx, capri.RewindRequest{
		Action:           capri.RewindActionExecute,
		Mode:             capri.ConversationAndFiles,
		EntryID:          mainList.Points[0].EntryID,
		PreviewID:        preview.PreviewID,
		Confirmed:        true,
		ConfirmConflicts: len(preview.Conflicts) > 0,
		Target:           capri.Target{SessionID: id, Cwd: cwd},
	})
	if err != nil || applied.Warning != "" {
		t.Fatalf("Rewind(execute, 0, all) on main: res=%+v err=%v", applied, err)
	}
	if got, err := os.ReadFile(mathFile); err != nil || string(got) != origMath {
		t.Fatalf("src/math.ts not restored after rewind(0, all): got=%q err=%v", got, err)
	}
}
