package rpc

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func pbBytes(field protowire.Number, v []byte) []byte {
	var b []byte
	b = protowire.AppendTag(b, field, protowire.BytesType)
	return protowire.AppendBytes(b, v)
}

func pbString(field protowire.Number, s string) []byte {
	return pbBytes(field, []byte(s))
}

func pbVarint(field protowire.Number, v uint64) []byte {
	var b []byte
	b = protowire.AppendTag(b, field, protowire.VarintType)
	return protowire.AppendVarint(b, v)
}

func pbTimestamp(field protowire.Number, t time.Time) []byte {
	raw, _ := proto.Marshal(timestamppb.New(t))
	return pbBytes(field, raw)
}

func pbConcat(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func TestAGYLocalReplayAndEditPatch(t *testing.T) {
	home := t.TempDir()
	if runtime.GOOS == "windows" {
		t.Setenv("USERPROFILE", home)
	} else {
		t.Setenv("HOME", home)
	}
	cwd := t.TempDir()
	const native = "1b83525b-a0ba-49ed-b916-72f7d2574f08"
	base := filepath.Join(home, ".gemini", "antigravity-cli")
	uploadDir := filepath.Join(base, "brain", native, ".user_uploaded")
	if err := os.MkdirAll(uploadDir, 0o700); err != nil {
		t.Fatal(err)
	}
	imgPath := filepath.Join(uploadDir, "shot.png")
	if err := os.WriteFile(imgPath, []byte("png-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}

	uri := url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(cwd), "/")}
	uris, _ := json.Marshal([]string{uri.String()})
	runSummary := fixtureDB(t, filepath.Join(base, "conversation_summaries.db"))
	runSummary(`CREATE TABLE conversation_summaries(conversation_id,workspace_uris,title,preview,last_modified_time,step_count,parent_conversation_id,nesting_depth,app_data_dir,status,not_fully_idle,killed,agent_name)`)
	runSummary(`INSERT INTO conversation_summaries VALUES(?,?,'local test','preview',datetime('now'),7,'',0,'antigravity-cli','CASCADE_RUN_STATUS_IDLE',0,0,'')`, native, string(uris))

	t0 := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	runSteps := fixtureDB(t, filepath.Join(base, "conversations", native+".db"))
	runSteps(`CREATE TABLE steps(idx INTEGER PRIMARY KEY, step_type INTEGER, status INTEGER, metadata BLOB, error_details BLOB, step_payload BLOB)`)

	// Step 0: USER_INPUT with text + uploaded image
	userMeta := pbTimestamp(1, t0)
	media := pbConcat(pbString(1, "image/png"), pbString(5, imgPath))
	userPayload := pbBytes(19, pbConcat(pbString(2, "fix diff"), pbBytes(9, media)))
	runSteps(`INSERT INTO steps VALUES(0, 14, 3, ?, NULL, ?)`, userMeta, userPayload)

	// Step 1: PLANNER_RESPONSE with thinking + duration
	planMeta := pbConcat(pbTimestamp(1, t0.Add(time.Second)), pbTimestamp(7, t0.Add(6*time.Second)), pbTimestamp(8, t0.Add(6*time.Second)))
	durRaw, _ := proto.Marshal(durationpb.New(2500 * time.Millisecond))
	planPayload := pbBytes(20, pbConcat(pbString(3, "let me inspect"), pbBytes(11, durRaw)))
	runSteps(`INSERT INTO steps VALUES(1, 15, 3, ?, NULL, ?)`, planMeta, planPayload)

	// Step 2: GENERIC edit_file with 600-line FileEdit protobuf (only +2/-1 changed)
	editPath := filepath.Join(cwd, "big.go")
	editArgs, _ := json.Marshal(object{"Path": editPath, "Target": "line 100", "Replacement": "line 100 new\nextra"})
	editMeta := pbConcat(
		pbTimestamp(1, t0.Add(7*time.Second)),
		pbTimestamp(8, t0.Add(8*time.Second)),
		pbBytes(4, pbConcat(pbString(1, "call-edit"), pbString(2, "edit_file"), pbString(3, string(editArgs)))),
	)
	var lineEntries []byte
	for i := 1; i <= 600; i++ {
		if i == 100 {
			lineEntries = append(lineEntries, pbBytes(3, pbConcat(pbString(1, "line 100"), pbVarint(2, 2)))...)
			lineEntries = append(lineEntries, pbBytes(3, pbConcat(pbString(1, "line 100 new"), pbVarint(2, 1)))...)
			lineEntries = append(lineEntries, pbBytes(3, pbConcat(pbString(1, "extra"), pbVarint(2, 1)))...)
			continue
		}
		lineEntries = append(lineEntries, pbBytes(3, pbConcat(pbString(1, fmt.Sprintf("line %d", i)), pbVarint(2, 3)))...)
	}
	fileEditVal := pbConcat(
		pbVarint(1, 3),
		pbString(2, editPath),
		pbBytes(3, pbConcat(pbVarint(2, 600), pbBytes(3, lineEntries))),
		pbBytes(4, pbConcat(pbVarint(1, 2), pbVarint(2, 1))),
	)
	editAny := pbConcat(pbString(1, "type.googleapis.com/exa.cortex.core.tools.FileEdit"), pbBytes(2, fileEditVal))
	editPayload := pbBytes(140, pbBytes(2, pbConcat(pbString(1, "Made 1 replacement"), pbBytes(6, editAny))))
	runSteps(`INSERT INTO steps VALUES(2, 132, 3, ?, NULL, ?)`, editMeta, editPayload)

	// Step 3: GENERIC write_file with pure inserts + trailing empty sentinel line
	writePath := filepath.Join(cwd, "new.go")
	writeArgs, _ := json.Marshal(object{"Path": writePath, "Content": "package p\nvar x = 1\n"})
	writeMeta := pbConcat(
		pbTimestamp(1, t0.Add(9*time.Second)),
		pbBytes(4, pbConcat(pbString(1, "call-write"), pbString(2, "write_file"), pbString(3, string(writeArgs)))),
	)
	writeLines := pbConcat(
		pbBytes(3, pbConcat(pbString(1, "package p"), pbVarint(2, 1))),
		pbBytes(3, pbConcat(pbString(1, "var x = 1"), pbVarint(2, 1))),
		pbBytes(3, pbVarint(2, 1)), // trailing newline sentinel
	)
	writeVal := pbConcat(pbVarint(1, 1), pbString(2, writePath), pbBytes(3, pbBytes(3, writeLines)))
	writeAny := pbConcat(pbString(1, "type.googleapis.com/exa.cortex.core.tools.FileEdit"), pbBytes(2, writeVal))
	writePayload := pbBytes(140, pbBytes(2, pbConcat(pbString(1, "Created file."), pbBytes(6, writeAny))))
	runSteps(`INSERT INTO steps VALUES(3, 132, 3, ?, NULL, ?)`, writeMeta, writePayload)

	// Step 4: GENERIC failed read_file with error_details
	readArgs, _ := json.Marshal(object{"Path": filepath.Join(cwd, "missing.go")})
	readMeta := pbConcat(
		pbTimestamp(1, t0.Add(10*time.Second)),
		pbBytes(4, pbConcat(pbString(1, "call-read"), pbString(2, "read_file"), pbString(3, string(readArgs)))),
	)
	runSteps(`INSERT INTO steps VALUES(4, 132, 7, ?, ?, ?)`, readMeta, pbString(2, "file does not exist"), pbBytes(140, nil))

	// Step 5: GENERIC cancelled run_command (status=6, exit_code=-1)
	cmdArgs, _ := json.Marshal(object{"CommandLine": "sleep 99"})
	cmdMeta := pbConcat(
		pbTimestamp(1, t0.Add(11*time.Second)),
		pbBytes(4, pbConcat(pbString(1, "call-cmd"), pbString(2, "run_command"), pbString(3, string(cmdArgs)))),
	)
	cmdAny := pbConcat(pbString(1, "type.googleapis.com/exa.cortex.core.tools.RunCommand"), pbBytes(2, pbVarint(1, ^uint64(0))))
	cmdPayload := pbBytes(140, pbBytes(2, pbConcat(pbString(1, "Command was terminated."), pbBytes(6, cmdAny))))
	runSteps(`INSERT INTO steps VALUES(5, 132, 6, ?, NULL, ?)`, cmdMeta, cmdPayload)

	// Step 6: final PLANNER_RESPONSE text
	finalMeta := pbConcat(pbTimestamp(1, t0.Add(12*time.Second)), pbTimestamp(8, t0.Add(15*time.Second)))
	finalPayload := pbBytes(20, pbString(8, "all done"))
	runSteps(`INSERT INTO steps VALUES(6, 15, 3, ?, NULL, ?)`, finalMeta, finalPayload)

	// Bin is invalid: proves local replay never spawns agy.
	driver := &Driver{Kind: "agy", Bin: "never-launch", Env: []string{"HOME=" + home}}
	src := protocol.HistorySource{ID: driver.ArchiveID(native), NativeID: native, Cwd: cwd}

	// Wrong workspace must fail with ErrConflict.
	foreign := src
	foreign.Cwd = t.TempDir()
	if _, err := driver.Replay(t.Context(), foreign); !errors.Is(err, protocol.ErrConflict) {
		t.Fatalf("expected ErrConflict for foreign workspace, got %v", err)
	}

	rows, err := driver.Replay(t.Context(), src)
	if err != nil {
		t.Fatalf("local replay failed: %v", err)
	}
	// user text, user image, thought, edit, write, read(failed), run_command(failed), agent text, turn_completed = 9 rows
	if len(rows) != 9 {
		t.Fatalf("got %d rows, want 9: %+v", len(rows), rows)
	}

	// Check user image injected directly from USER_INPUT media field.
	imgUpd := stdio.Map(stdio.Map(rows[1]["params"])["update"])
	imgContent := stdio.Map(imgUpd["content"])
	if imgUpd["sessionUpdate"] != "user_message_chunk" || imgContent["type"] != "image" ||
		imgContent["mimeType"] != "image/png" || imgContent["data"] != base64.StdEncoding.EncodeToString([]byte("png-bytes")) {
		t.Fatalf("unexpected image row: %+v", rows[1])
	}

	// Check thought timing span attached without second DB query.
	thoughtMeta := stdio.Map(stdio.Map(rows[2]["params"])["_meta"])
	if thoughtMeta["thoughtStartMs"] != t0.Add(time.Second).UnixMilli() ||
		thoughtMeta["thoughtEndMs"] != t0.Add(3500*time.Millisecond).UnixMilli() {
		t.Fatalf("unexpected thought timing: %+v", thoughtMeta)
	}

	// Check edit_file converted to compact patch.v1 with exact +2/-1 counts.
	editUpd := stdio.Map(stdio.Map(rows[3]["params"])["update"])
	editOut := stdio.Map(editUpd["rawOutput"])
	if editUpd["toolFormat"] != "patch.v1" || editUpd["kind"] != "edit" || editUpd["title"] != "File big.go" ||
		editOut["insertions"] != 2 || editOut["deletions"] != 1 {
		t.Fatalf("unexpected edit update: %+v", editUpd)
	}
	patchText := stdio.Text(stdio.Map(stdio.Map(stdio.List(editUpd["content"])[0])["content"])["text"])
	if !strings.Contains(patchText, "@@ -97,7 +97,8 @@") || strings.Count(patchText, "\n") > 20 {
		t.Fatalf("expected compact hunk around line 100, got:\n%s", patchText)
	}

	// Check write_file pure-add patch trimmed trailing empty sentinel line (+2/-0).
	writeUpd := stdio.Map(stdio.Map(rows[4]["params"])["update"])
	writeOut := stdio.Map(writeUpd["rawOutput"])
	if writeUpd["toolFormat"] != "patch.v1" || writeOut["insertions"] != 2 || writeOut["deletions"] != 0 {
		t.Fatalf("unexpected write update: %+v", writeUpd)
	}

	// Check failed read_file propagated error_details.
	readUpd := stdio.Map(stdio.Map(rows[5]["params"])["update"])
	if readUpd["status"] != "failed" || readUpd["rawOutput"] != "file does not exist" {
		t.Fatalf("unexpected failed read: %+v", readUpd)
	}

	// Check cancelled run_command preserved exit_code=-1 and failed status.
	cmdUpd := stdio.Map(stdio.Map(rows[6]["params"])["update"])
	cmdOut := stdio.Map(cmdUpd["rawOutput"])
	if cmdUpd["status"] != "failed" || cmdOut["exit_code"] != -1 {
		t.Fatalf("unexpected cancelled command: %+v", cmdUpd)
	}

	// Check turn_completed carries real elapsed_ms (15s).
	doneUpd := stdio.Map(stdio.Map(rows[8]["params"])["update"])
	if doneUpd["sessionUpdate"] != "turn_completed" || doneUpd["elapsed_ms"] != int64(15000) {
		t.Fatalf("unexpected turn_completed: %+v", doneUpd)
	}

	question := pbConcat(pbString(1, "ask-1"), pbString(2, "ask_question"),
		pbString(3, `{"questions":[{"question":"Color?","options":["Red","Blue"]}]}`))
	runSteps(`INSERT INTO steps VALUES(7, 132, 9, ?, NULL, ?)`, pbBytes(4, question), pbBytes(140, nil))
	rows, err = driver.Replay(t.Context(), src)
	if err != nil || len(rows) != 10 {
		t.Fatalf("waiting question replay: %d rows, %v", len(rows), err)
	}
	if end := stdio.Map(stdio.Map(rows[9]["params"])["update"]); end["stop_reason"] != "incomplete" {
		t.Fatalf("waiting question reported a finished turn: %+v", end)
	}
	waiting := stdio.Map(stdio.Map(rows[8]["params"])["update"])
	if waiting["status"] != "waiting" || waiting["toolFormat"] != "question.draft.v1" || stdio.Map(waiting["args"])["questions"] == nil {
		t.Fatalf("lost waiting question: %+v", waiting)
	}
}

func TestAGYLiveEditDiffNormalizedToPatch(t *testing.T) {
	var oldLines, newLines []string
	for i := 1; i <= 500; i++ {
		oldLines = append(oldLines, fmt.Sprintf("row %d", i))
		if i == 250 {
			newLines = append(newLines, "row 250 updated")
		} else {
			newLines = append(newLines, fmt.Sprintf("row %d", i))
		}
	}
	var got protocol.Event
	p := &peer{
		driver: &Driver{Kind: "agy"},
		sink:   protocol.Sink{Emit: func(ev protocol.Event) { got = ev }},
	}
	p.acpTool(object{
		"sessionUpdate": "tool_call_update",
		"toolCallId":    "tc-1",
		"kind":          "edit",
		"status":        "completed",
		"title":         "File big.go",
		"content": []any{object{
			"type":    "diff",
			"path":    "/ws/big.go",
			"oldText": strings.Join(oldLines, "\n") + "\n",
			"newText": strings.Join(newLines, "\n") + "\n",
		}},
	})
	if got.Tool == nil || got.Tool.Extra["toolFormat"] != "patch.v1" {
		t.Fatalf("expected patch.v1 tool, got %+v", got.Tool)
	}
	out := stdio.Map(got.Tool.RawOutput)
	if out["insertions"] != 1 || out["deletions"] != 1 {
		t.Fatalf("expected (+1/-1), got %+v", out)
	}
	text := stdio.Text(stdio.Map(stdio.Map(stdio.List(got.Tool.Content)[0])["content"])["text"])
	if !strings.Contains(text, "-row 250\n+row 250 updated\n") || strings.Count(text, "\n") > 15 {
		t.Fatalf("unexpected live patch:\n%s", text)
	}
}

func TestAGYResumeRejectsUnavailableEffort(t *testing.T) {
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	driver := &Driver{Kind: "agy", Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=agy", "CAPRI_TEST_RPC_RESUME=1"}}
	opts := protocol.OpenOptions{Cwd: t.TempDir(), ID: "resume", NativeID: "same-native-id", Model: "alpha", Effort: "medium"}
	if p, _, err := driver.Open(t.Context(), opts, protocol.Sink{}); p != nil || !errors.Is(err, protocol.ErrInvalid) {
		t.Fatalf("unsupported saved effort was accepted: peer=%v err=%v", p, err)
	}
	opts.SelectingModel = true
	p, result, err := driver.Open(t.Context(), opts, protocol.Sink{})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if result.Model != opts.Model || result.Effort != "high" {
		t.Fatalf("model picker must see the actual ACP controls: %+v", result)
	}
	if err := p.(protocol.Models).SetModel(t.Context(), opts.Model, "low"); err != nil {
		t.Fatalf("could not replace stale preference: %v", err)
	}
}

func TestAGYWorkspaceProcessPool(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	wsA, wsB, extra1, extra2 := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	driver := &Driver{Kind: "agy", Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=agy", "CAPRI_TEST_AGY_MULTI=1"}}

	// Two sessions in the same (cwd, additionalDirectories) — even in different
	// order / with duplicates — must share one warm agy acp process.
	sink := protocol.Sink{Emit: func(protocol.Event) {}}
	p1, r1, err := driver.Open(ctx, protocol.OpenOptions{ID: "s1", Cwd: wsA, AdditionalDirectories: []string{extra2, extra1, wsA}}, sink)
	if err != nil {
		t.Fatal(err)
	}
	defer p1.Close()
	p2, r2, err := driver.Open(ctx, protocol.OpenOptions{ID: "s2", Cwd: wsA, AdditionalDirectories: []string{extra1, extra2, extra1}}, sink)
	if err != nil {
		t.Fatal(err)
	}
	defer p2.Close()
	pid := func(p protocol.Peer) int { return p.(*peer).AgentPID() }
	if pid(p1) == 0 || pid(p1) != pid(p2) {
		t.Fatalf("same workspace should reuse one process: pid1=%d pid2=%d", pid(p1), pid(p2))
	}

	// Per-session commands must stay isolated on the shared connection.
	c1, err := p1.(protocol.Commands).Commands(ctx)
	if err != nil || len(c1) != 1 || c1[0].Name != "cmd-"+r1.NativeID {
		t.Fatalf("unexpected commands for p1: %+v %v", c1, err)
	}
	c2, err := p2.(protocol.Commands).Commands(ctx)
	if err != nil || len(c2) != 1 || c2[0].Name != "cmd-"+r2.NativeID {
		t.Fatalf("unexpected commands for p2: %+v %v", c2, err)
	}

	// Different additionalDirectories or different cwd must get isolated processes.
	p3, _, err := driver.Open(ctx, protocol.OpenOptions{ID: "s3", Cwd: wsA}, protocol.Sink{})
	if err != nil {
		t.Fatal(err)
	}
	defer p3.Close()
	if pid(p3) == pid(p1) {
		t.Fatalf("different additionalDirectories must not share process: pid=%d", pid(p3))
	}

	p4, _, err := driver.Open(ctx, protocol.OpenOptions{ID: "s4", Cwd: wsB}, protocol.Sink{})
	if err != nil {
		t.Fatal(err)
	}
	defer p4.Close()
	if pid(p4) == pid(p1) || pid(p4) == pid(p3) {
		t.Fatalf("different cwd must not share process: p1=%d p3=%d p4=%d", pid(p1), pid(p3), pid(p4))
	}

	// Closing p1 sends session/close while keeping p2's shared process alive.
	p1.Close()
	select {
	case <-p1.(*peer).agyDone:
	case <-time.After(time.Second):
		t.Fatal("closed peer's activity watcher remained on the shared process")
	}
	select {
	case <-p2.(*peer).agyDone:
		t.Fatal("closing sibling session stopped this peer's activity watcher")
	case <-p2.Done():
		t.Fatal("closing sibling session unexpectedly killed shared agy process")
	case <-time.After(100 * time.Millisecond):
	}
	if _, err := p2.(protocol.ModeController).Modes(ctx, capri.ModePatch{}); err != nil {
		t.Fatalf("p2 unusable after p1 closed: %v", err)
	}

	// Closing the last peer in the workspace shuts down the shared process.
	p2.Close()
	select {
	case <-p2.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("shared agy process did not exit after last peer closed")
	}
}

func TestAGYMultiFilePatchCountsChangedPaths(t *testing.T) {
	update := object{"content": []any{
		object{"type": "diff", "path": "a", "oldText": "old", "newText": "first"},
		object{"type": "diff", "path": "a", "oldText": "first", "newText": "next"},
		object{"type": "diff", "path": "b", "newText": "created"},
		object{"type": "diff", "path": "unchanged", "oldText": "x", "newText": "x"},
	}}
	out := object{}
	if !agyNormalizeEditDiffBlocks(update, out) || out["fileCount"] != 2 || len(stdio.List(update["locations"])) != 2 {
		t.Fatalf("multi-file AGY patch: %v %v", out, update)
	}
}

func TestAGYLocalReplayCompaction(t *testing.T) {
	home := t.TempDir()
	if runtime.GOOS == "windows" {
		t.Setenv("USERPROFILE", home)
	} else {
		t.Setenv("HOME", home)
	}
	cwd := t.TempDir()
	const native = "2c83525b-a0ba-49ed-b916-72f7d2574f09"
	base := filepath.Join(home, ".gemini", "antigravity-cli")
	uri := url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(cwd), "/")}
	uris, _ := json.Marshal([]string{uri.String()})
	runSummary := fixtureDB(t, filepath.Join(base, "conversation_summaries.db"))
	runSummary(`CREATE TABLE conversation_summaries(conversation_id,workspace_uris,title,preview,last_modified_time,step_count,parent_conversation_id,nesting_depth,app_data_dir,status,not_fully_idle,killed,agent_name)`)
	runSummary(`INSERT INTO conversation_summaries VALUES(?,?,'compact replay','preview',datetime('now'),7,'',0,'antigravity-cli','CASCADE_RUN_STATUS_IDLE',0,0,'')`, native, string(uris))

	t0 := time.Date(2027, 1, 1, 21, 5, 0, 0, time.UTC)
	runSteps := fixtureDB(t, filepath.Join(base, "conversations", native+".db"))
	runSteps(`CREATE TABLE steps(idx INTEGER PRIMARY KEY, step_type INTEGER, status INTEGER, metadata BLOB, error_details BLOB, step_payload BLOB)`)

	// Turn 1
	runSteps(`INSERT INTO steps VALUES(0, 14, 3, ?, NULL, ?)`, pbTimestamp(1, t0), pbBytes(19, pbString(2, "first")))
	runSteps(`INSERT INTO steps VALUES(1, 15, 3, ?, NULL, ?)`,
		pbConcat(pbTimestamp(1, t0.Add(time.Second)), pbTimestamp(8, t0.Add(2*time.Second))),
		pbBytes(20, pbString(8, "reply-1")))

	// Manual /compact + CHECKPOINT (37s)
	runSteps(`INSERT INTO steps VALUES(2, 14, 3, ?, NULL, ?)`, pbTimestamp(1, t0.Add(10*time.Second)), pbBytes(19, pbString(2, "/compact")))
	runSteps(`INSERT INTO steps VALUES(3, 23, 3, ?, NULL, ?)`,
		pbConcat(pbTimestamp(1, t0.Add(10*time.Second)), pbTimestamp(8, t0.Add(47*time.Second))),
		pbVarint(1, 23))

	// Turn 2 with mid-turn auto-compaction CHECKPOINT
	runSteps(`INSERT INTO steps VALUES(4, 14, 3, ?, NULL, ?)`, pbTimestamp(1, t0.Add(60*time.Second)), pbBytes(19, pbString(2, "second")))
	runSteps(`INSERT INTO steps VALUES(5, 23, 3, ?, NULL, ?)`,
		pbConcat(pbTimestamp(1, t0.Add(61*time.Second)), pbTimestamp(8, t0.Add(66*time.Second))),
		pbVarint(1, 23))
	runSteps(`INSERT INTO steps VALUES(6, 15, 3, ?, NULL, ?)`,
		pbConcat(pbTimestamp(1, t0.Add(67*time.Second)), pbTimestamp(8, t0.Add(70*time.Second))),
		pbBytes(20, pbString(8, "reply-2")))

	driver := &Driver{Kind: "agy", Bin: "never-launch", Env: []string{"HOME=" + home}}
	src := protocol.HistorySource{ID: driver.ArchiveID(native), NativeID: native, Cwd: cwd}
	rows, err := driver.Replay(t.Context(), src)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	var kinds []string
	var manualCompact, autoCompact object
	for _, row := range rows {
		upd := stdio.Map(stdio.Map(row["params"])["update"])
		su := stdio.Text(upd["sessionUpdate"])
		kinds = append(kinds, su)
		if su == "user_message_chunk" && stdio.Text(stdio.Map(upd["content"])["text"]) == "/compact" {
			t.Fatalf("manual /compact must not replay as a user message: %+v", row)
		}
		if su == string(protocol.CompactCompleted) {
			if upd["reason"] == "manual" {
				manualCompact = upd
			} else if upd["reason"] == "auto" {
				autoCompact = upd
			}
		}
	}
	want := []string{
		"user_message_chunk", "agent_message_chunk", "turn_completed",
		string(protocol.CompactCompleted),
		"user_message_chunk", string(protocol.CompactCompleted), "agent_message_chunk", "turn_completed",
	}
	if len(kinds) != len(want) {
		t.Fatalf("got kinds %v, want %v", kinds, want)
	}
	for i := range want {
		if kinds[i] != want[i] {
			t.Fatalf("got kinds %v, want %v", kinds, want)
		}
	}
	if manualCompact["elapsed_ms"] != int64(37000) || autoCompact["elapsed_ms"] != int64(5000) {
		t.Fatalf("unexpected compaction elapsed_ms: manual=%+v auto=%+v", manualCompact, autoCompact)
	}
}
