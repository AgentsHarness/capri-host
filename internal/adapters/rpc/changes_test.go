package rpc

import (
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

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

func TestAGYSessionChangesFromLocalReplay(t *testing.T) {
	home := t.TempDir()
	if runtime.GOOS == "windows" {
		t.Setenv("USERPROFILE", home)
	} else {
		t.Setenv("HOME", home)
	}
	cwd := t.TempDir()
	const native = "2b83525b-a0ba-49ed-b916-72f7d2574f08"
	base := filepath.Join(home, ".gemini", "antigravity-cli")

	uri := url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(cwd), "/")}
	uris, _ := json.Marshal([]string{uri.String()})
	runSummary := fixtureDB(t, filepath.Join(base, "conversation_summaries.db"))
	runSummary(`CREATE TABLE conversation_summaries(conversation_id,workspace_uris,title,preview,last_modified_time,step_count,parent_conversation_id,nesting_depth,app_data_dir,status,not_fully_idle,killed,agent_name)`)
	runSummary(`INSERT INTO conversation_summaries VALUES(?,?,'changes test','preview',datetime('now'),5,'',0,'antigravity-cli','CASCADE_RUN_STATUS_IDLE',0,0,'')`, native, string(uris))

	t0 := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	runSteps := fixtureDB(t, filepath.Join(base, "conversations", native+".db"))
	runSteps(`CREATE TABLE steps(idx INTEGER PRIMARY KEY, step_type INTEGER, status INTEGER, metadata BLOB, error_details BLOB, step_payload BLOB)`)

	runSteps(`INSERT INTO steps VALUES(0, 14, 3, ?, NULL, ?)`, pbTimestamp(1, t0), pbBytes(19, pbString(2, "edit math.ts")))

	// Completed edit_file (+4/-0) stored with FileEdit protobuf.
	mathPath := filepath.Join(cwd, "src", "math.ts")
	editArgs, _ := json.Marshal(object{"Path": mathPath, "Target": "export const a = 1", "Replacement": "export const a = 1\n// 1\n// 2\n// 3\n// 4"})
	editMeta := pbConcat(
		pbTimestamp(1, t0.Add(time.Second)),
		pbTimestamp(8, t0.Add(2*time.Second)),
		pbBytes(4, pbConcat(pbString(1, "call-edit"), pbString(2, "edit_file"), pbString(3, string(editArgs)))),
	)
	editLines := pbConcat(
		pbBytes(3, pbConcat(pbString(1, "export const a = 1"), pbVarint(2, 3))),
		pbBytes(3, pbConcat(pbString(1, "// 1"), pbVarint(2, 1))),
		pbBytes(3, pbConcat(pbString(1, "// 2"), pbVarint(2, 1))),
		pbBytes(3, pbConcat(pbString(1, "// 3"), pbVarint(2, 1))),
		pbBytes(3, pbConcat(pbString(1, "// 4"), pbVarint(2, 1))),
	)
	fileEditVal := pbConcat(pbVarint(1, 3), pbString(2, mathPath), pbBytes(3, pbBytes(3, editLines)))
	editAny := pbConcat(pbString(1, "type.googleapis.com/exa.cortex.core.tools.FileEdit"), pbBytes(2, fileEditVal))
	editPayload := pbBytes(140, pbBytes(2, pbConcat(pbString(1, "Updated src/math.ts"), pbBytes(6, editAny))))
	runSteps(`INSERT INTO steps VALUES(1, 132, 3, ?, NULL, ?)`, editMeta, editPayload)

	// Completed write_file (+2/-0).
	newPath := filepath.Join(cwd, "src", "new.ts")
	writeArgs, _ := json.Marshal(object{"Path": newPath, "Content": "export const x = 1\nexport const y = 2\n"})
	writeMeta := pbConcat(
		pbTimestamp(1, t0.Add(3*time.Second)),
		pbBytes(4, pbConcat(pbString(1, "call-write"), pbString(2, "write_file"), pbString(3, string(writeArgs)))),
	)
	writeLines := pbConcat(
		pbBytes(3, pbConcat(pbString(1, "export const x = 1"), pbVarint(2, 1))),
		pbBytes(3, pbConcat(pbString(1, "export const y = 2"), pbVarint(2, 1))),
		pbBytes(3, pbVarint(2, 1)),
	)
	writeVal := pbConcat(pbVarint(1, 1), pbString(2, newPath), pbBytes(3, pbBytes(3, writeLines)))
	writeAny := pbConcat(pbString(1, "type.googleapis.com/exa.cortex.core.tools.FileEdit"), pbBytes(2, writeVal))
	writePayload := pbBytes(140, pbBytes(2, pbConcat(pbString(1, "Created src/new.ts"), pbBytes(6, writeAny))))
	runSteps(`INSERT INTO steps VALUES(2, 132, 3, ?, NULL, ?)`, writeMeta, writePayload)

	// Failed edit_file (status=7) must be ignored.
	badPath := filepath.Join(cwd, "src", "broken.ts")
	badArgs, _ := json.Marshal(object{"Path": badPath, "Target": "a", "Replacement": "b"})
	badMeta := pbConcat(pbTimestamp(1, t0.Add(4*time.Second)), pbBytes(4, pbConcat(pbString(1, "call-bad"), pbString(2, "edit_file"), pbString(3, string(badArgs)))))
	runSteps(`INSERT INTO steps VALUES(3, 132, 7, ?, ?, ?)`, badMeta, pbString(2, "target not found"), pbBytes(140, nil))

	// Cancelled edit_file (status=6) must be ignored.
	cancelPath := filepath.Join(cwd, "src", "cancelled.ts")
	cancelArgs, _ := json.Marshal(object{"Path": cancelPath, "Target": "a", "Replacement": "b"})
	cancelMeta := pbConcat(pbTimestamp(1, t0.Add(5*time.Second)), pbBytes(4, pbConcat(pbString(1, "call-cancel"), pbString(2, "edit_file"), pbString(3, string(cancelArgs)))))
	runSteps(`INSERT INTO steps VALUES(4, 132, 6, ?, NULL, ?)`, cancelMeta, pbBytes(140, nil))

	driver := &Driver{Kind: "agy", Bin: "/nonexistent/agy", Env: []string{"HOME=" + home}}
	src := protocol.HistorySource{ID: driver.ArchiveID(native), NativeID: native, Cwd: cwd}
	res, err := driver.sessionChanges(t.Context(), src, nil)
	if err != nil {
		t.Fatalf("agy sessionChanges failed: %v", err)
	}
	files := res.(object)["files"].([]timeline.SessionDiffFile)
	if len(files) != 2 {
		t.Fatalf("expected 2 changed files, got %d: %+v", len(files), files)
	}
	if files[0].Path != "src/math.ts" || files[0].Additions != 4 || files[0].Deletions != 0 || files[0].Status != "modified" {
		t.Fatalf("unexpected math.ts diff: %+v", files[0])
	}
	if files[1].Path != "src/new.ts" || files[1].Additions != 2 || files[1].Deletions != 0 || files[1].Status != "added" {
		t.Fatalf("unexpected new.ts diff: %+v", files[1])
	}
}

func TestCollectAGYChangesSymlinkAndRawInputFallback(t *testing.T) {
	realDir := t.TempDir()
	linkParent := t.TempDir()
	linkCwd := filepath.Join(linkParent, "repo-link")
	if err := os.Symlink(realDir, linkCwd); err != nil {
		t.Skip("symlink unavailable:", err)
	}
	realTarget := filepath.Join(realDir, "src", "math.ts")
	rows := []object{
		{
			"method": "session/update",
			"params": object{
				"update": object{
					"sessionUpdate": "tool_call",
					"toolCallId":    "tc-1",
					"name":          "edit_file",
					"kind":          "edit",
					"status":        "completed",
					"toolFormat":    "patch.v1",
					"content":       toolText("--- " + filepath.ToSlash(realTarget) + "\n+++ " + filepath.ToSlash(realTarget) + "\n@@ -1,1 +1,2 @@\n a\n+b\n"),
				},
			},
		},
		{
			"method": "session/update",
			"params": object{
				"update": object{
					"sessionUpdate": "tool_call",
					"toolCallId":    "tc-2",
					"name":          "edit_file",
					"kind":          "edit",
					"status":        "completed",
					"rawInput": object{
						"Path":        filepath.Join(realDir, "src", "fallback.ts"),
						"Target":      "old",
						"Replacement": "new1\nnew2",
					},
				},
			},
		},
	}
	files := collectAGYChanges(linkCwd, rows)
	if len(files) != 2 {
		t.Fatalf("got %d files: %+v", len(files), files)
	}
	if files[0].Path != "src/math.ts" || files[0].Additions != 1 || files[0].Deletions != 0 {
		t.Fatalf("unexpected symlink-normalized file: %+v", files[0])
	}
	if files[1].Path != "src/fallback.ts" || files[1].Additions != 2 || files[1].Deletions != 1 {
		t.Fatalf("unexpected rawInput fallback file: %+v", files[1])
	}
}
