package rpc

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/timeline"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	agyStepUserInput       = 14
	agyStepPlannerResponse = 15
	agyStepCheckpoint      = 23
	agyStepGenericTool     = 132

	agyStatusPending   = 1
	agyStatusRunning   = 2
	agyStatusDone      = 3
	agyStatusCancelled = 6
	agyStatusError     = 7
	agyStatusWaiting   = 9

	agyDiffContextLines = 3
)

func agyVarint(data []byte, field protowire.Number) (uint64, bool) {
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return 0, false
		}
		data = data[n:]
		if num == field && typ == protowire.VarintType {
			val, m := protowire.ConsumeVarint(data)
			if m < 0 {
				return 0, false
			}
			return val, true
		}
		size := protowire.ConsumeFieldValue(num, typ, data)
		if size < 0 {
			return 0, false
		}
		data = data[size:]
	}
	return 0, false
}

func agyForEachBytes(data []byte, field protowire.Number, visit func([]byte)) {
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return
		}
		data = data[n:]
		if num == field && typ == protowire.BytesType {
			val, m := protowire.ConsumeBytes(data)
			if m < 0 {
				return
			}
			visit(val)
			data = data[m:]
			continue
		}
		size := protowire.ConsumeFieldValue(num, typ, data)
		if size < 0 {
			return
		}
		data = data[size:]
	}
}

func agyVerifySummaryWorkspace(ctx context.Context, summaryPath string, source protocol.HistorySource) error {
	if summaryPath == "" {
		return nil
	}
	db, err := archiveDB(summaryPath)
	if err != nil {
		return nil
	}
	defer db.Close()
	var uri string
	err = db.QueryRowContext(ctx, `SELECT json_extract(workspace_uris, '$[0]')
		FROM conversation_summaries
		WHERE conversation_id = ? AND parent_conversation_id = '' AND nesting_depth = 0
		AND app_data_dir = 'antigravity-cli'`, source.NativeID).Scan(&uri)
	if errors.Is(err, sql.ErrNoRows) || err != nil {
		return nil
	}
	cwd, ok := agyWorkspacePath(uri)
	if !ok || !protocol.SameWorkspace(cwd, source.Cwd) {
		return protocol.ErrConflict
	}
	return nil
}

// replayAGYLocal reads agy's local conversation SQLite database directly,
// avoiding the cold-start latency of spawning an `agy acp` process for
// read-only history replay. Returns ok=false when the local DB is absent or
// unreadable so the caller can fall back to ACP session/load.
func (d *Driver) replayAGYLocal(ctx context.Context, source protocol.HistorySource) ([]object, bool, error) {
	dbPath := d.agyConversationPath(source.NativeID)
	if dbPath == "" {
		return nil, false, nil
	}
	summaryPath, _ := d.agySummaryPath()
	if err := agyVerifySummaryWorkspace(ctx, summaryPath, source); err != nil {
		return nil, true, err
	}
	db, err := archiveDB(dbPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, nil
	}
	defer db.Close()

	qrows, err := db.QueryContext(ctx, `SELECT idx, step_type, status, metadata, error_details, step_payload FROM steps ORDER BY idx ASC`)
	if err != nil {
		if ctx.Err() != nil {
			return nil, true, ctx.Err()
		}
		return nil, false, nil
	}
	defer qrows.Close()

	uploadDir := d.agyUploadDir(source.NativeID)
	var rows []object
	var prompt string
	var turnStart, lastTurnEnd int64
	turn := 0
	answered := false
	waitingForAnswer := false
	sawAnyUserImage := false

	add := func(stamp int64, span protocol.ThoughtSpan, update object) {
		meta := object{"promptId": prompt}
		if stamp > 0 {
			meta["agentTimestampMs"] = float64(stamp)
		}
		if turnStart > 0 {
			meta["turnStartMs"] = float64(turnStart)
			meta["streamStartMs"] = float64(turnStart)
		}
		span.Attach(meta)
		row := object{
			"method": "session/update",
			"params": object{"sessionId": source.ID, "update": update, "_meta": meta},
		}
		if update["sessionUpdate"] != "turn_completed" {
			if stamp > 0 {
				row["timestamp"] = float64(stamp)
			} else {
				row["timestamp"] = 0
			}
		} else if stamp > 0 {
			row["timestamp"] = float64(stamp)
		}
		rows = append(rows, row)
		waitingForAnswer = update["status"] == "waiting"
	}

	finish := func() {
		endStamp := lastTurnEnd
		update := object{"sessionUpdate": "turn_completed", "stop_reason": "end_turn", "prompt_id": prompt}
		// Close the replay window without claiming success or leaving a live timer.
		if waitingForAnswer {
			update["stop_reason"] = "incomplete"
		} else if turnStart > 0 && endStamp >= turnStart {
			update["elapsed_ms"] = endStamp - turnStart
		}
		add(endStamp, protocol.ThoughtSpan{}, update)
	}

	stepCount := 0
	lastInProgress := false
	type agyPendingCompact struct {
		created, completed int64
		text               string
	}
	var pendingCompact *agyPendingCompact
	flushPendingCompact := func() {
		if pendingCompact == nil {
			return
		}
		pc := pendingCompact
		pendingCompact = nil
		turn++
		prompt = fmt.Sprintf("agy-%d", turn)
		turnStart = pc.created
		lastTurnEnd = pc.completed
		add(pc.created, protocol.ThoughtSpan{}, object{
			"sessionUpdate": "user_message_chunk",
			"content":       object{"type": "text", "text": pc.text},
		})
		finish()
		prompt = ""
		answered = false
		turnStart = 0
		lastTurnEnd = 0
	}
	for qrows.Next() {
		if err := ctx.Err(); err != nil {
			return nil, true, err
		}
		var idx, stepType, status int
		var metaBytes, errBytes, payload []byte
		if err := qrows.Scan(&idx, &stepType, &status, &metaBytes, &errBytes, &payload); err != nil {
			return nil, false, nil
		}
		stepCount++
		lastInProgress = status == agyStatusPending || status == agyStatusRunning
		if len(metaBytes) == 0 {
			metaBytes = agyField(payload, 5)
		}
		created := agyTimestamp(metaBytes, 1)
		finished := agyTimestamp(metaBytes, 7)
		completed := cmp.Or(agyTimestamp(metaBytes, 8), finished, created)

		switch stepType {
		case agyStepUserInput:
			flushPendingCompact()
			if answered {
				finish()
				prompt = ""
				answered = false
			}
			userInput := agyField(payload, 19)
			text := string(agyField(userInput, 2))
			var uploaded []agyUploadedImage
			if uploadDir != "" {
				agyForEachBytes(userInput, 9, func(media []byte) {
					rawPath := cmp.Or(string(agyField(media, 5)), string(agyField(media, 25)))
					name := agyUploadName(uploadDir, rawPath)
					if name == "" {
						return
					}
					mime := agyNormalizeImageMime(string(agyField(media, 1)), name)
					if mime == "" {
						return
					}
					uploaded = append(uploaded, agyUploadedImage{Name: name, MimeType: mime})
				})
			}
			imageBlocks := agyUploadBlocks(uploadDir, uploaded)
			if len(imageBlocks) > 0 {
				sawAnyUserImage = true
			}
			// Manual /compact stores a USER_INPUT immediately before CHECKPOINT.
			// Defer emitting it so a following CHECKPOINT replays as a compaction
			// event instead of a raw "/compact" user bubble.
			if strings.TrimSpace(text) == "/compact" && len(imageBlocks) == 0 {
				prompt = ""
				turnStart = 0
				lastTurnEnd = 0
				pendingCompact = &agyPendingCompact{created: created, completed: completed, text: text}
				continue
			}
			turn++
			prompt = fmt.Sprintf("agy-%d", turn)
			turnStart = created
			lastTurnEnd = completed
			if text != "" || len(imageBlocks) == 0 {
				add(created, protocol.ThoughtSpan{}, object{
					"sessionUpdate": "user_message_chunk",
					"content":       object{"type": "text", "text": text},
				})
			}
			for _, block := range imageBlocks {
				add(created, protocol.ThoughtSpan{}, object{
					"sessionUpdate": "user_message_chunk",
					"content":       block,
				})
			}

		case agyStepCheckpoint:
			reason := "auto"
			if pendingCompact != nil {
				reason = "manual"
				pendingCompact = nil
			}
			stamp := cmp.Or(completed, created)
			switch status {
			case agyStatusPending, agyStatusRunning:
				add(created, protocol.ThoughtSpan{}, object{
					"sessionUpdate": string(protocol.CompactStarted),
					"reason":        reason,
				})
			case agyStatusCancelled:
				add(stamp, protocol.ThoughtSpan{}, object{
					"sessionUpdate": string(protocol.CompactCancelled),
					"reason":        reason,
				})
			case agyStatusError:
				upd := object{
					"sessionUpdate": string(protocol.CompactFailed),
					"reason":        reason,
				}
				if msg := cmp.Or(string(agyField(errBytes, 2)), string(agyField(errBytes, 3))); msg != "" {
					upd["error"] = msg
				}
				add(stamp, protocol.ThoughtSpan{}, upd)
			default:
				upd := object{
					"sessionUpdate": string(protocol.CompactCompleted),
					"reason":        reason,
				}
				if created > 0 && completed >= created {
					upd["elapsed_ms"] = completed - created
				}
				add(stamp, protocol.ThoughtSpan{}, upd)
			}
			if reason == "auto" && completed > lastTurnEnd {
				lastTurnEnd = completed
			}

		case agyStepPlannerResponse:
			flushPendingCompact()
			resp := agyField(payload, 20)
			if len(resp) == 0 {
				continue
			}
			if prompt == "" {
				turn++
				prompt = fmt.Sprintf("agy-%d", turn)
				turnStart = created
			}
			msgID := fmt.Sprintf("step-%d", idx)
			if thinking := string(agyField(resp, 3)); thinking != "" {
				var span protocol.ThoughtSpan
				if status == agyStatusDone && created > 0 && finished > created {
					var dur durationpb.Duration
					if proto.Unmarshal(agyField(resp, 11), &dur) == nil && dur.IsValid() {
						ms := dur.AsDuration().Milliseconds()
						if ms > 0 && ms <= finished-created {
							span = dshSpan(source.NativeID, idx, created, created+ms)
						}
					}
				}
				answered = true
				add(created, span, object{
					"sessionUpdate": "agent_thought_chunk",
					"messageId":     msgID,
					"content":       object{"type": "text", "text": thinking},
				})
			}
			if text := cmp.Or(string(agyField(resp, 8)), string(agyField(resp, 1))); text != "" {
				answered = true
				add(cmp.Or(completed, created), protocol.ThoughtSpan{}, object{
					"sessionUpdate": "agent_message_chunk",
					"messageId":     msgID,
					"content":       object{"type": "text", "text": text},
				})
			}
			if completed > lastTurnEnd {
				lastTurnEnd = completed
			}

		case agyStepGenericTool:
			flushPendingCompact()
			update := agyLocalToolUpdate(source.Cwd, status, metaBytes, errBytes, payload)
			if update == nil {
				continue
			}
			if prompt == "" {
				turn++
				prompt = fmt.Sprintf("agy-%d", turn)
				turnStart = created
			}
			answered = true
			add(cmp.Or(created, completed), protocol.ThoughtSpan{}, update)
			if completed > lastTurnEnd {
				lastTurnEnd = completed
			}
		}
	}
	if err := qrows.Err(); err != nil {
		if ctx.Err() != nil {
			return nil, true, ctx.Err()
		}
		return nil, false, nil
	}
	if stepCount == 0 {
		return nil, false, nil
	}
	flushPendingCompact()
	if answered && !lastInProgress {
		finish()
	}
	if !sawAnyUserImage && uploadDir != "" {
		if info, err := os.Stat(uploadDir); err == nil && info.IsDir() {
			if prompts := agyReadUploadPrompts(uploadDir); len(prompts) > 0 {
				rows = agyInjectUserImages(source.ID, rows, uploadDir, prompts)
			}
		}
	}
	return d.replayAGYActivity(ctx, source, rows), true, nil
}

func agyLocalToolUpdate(cwd string, status int, metaBytes, errBytes, payload []byte) object {
	toolCall := agyField(metaBytes, 4)
	callID := string(agyField(toolCall, 1))
	name := string(agyField(toolCall, 2))
	step140 := agyField(payload, 140)

	var args object
	if rawJSON := agyField(toolCall, 3); len(rawJSON) > 0 {
		_ = json.Unmarshal(rawJSON, &args)
	}
	if args == nil && len(step140) > 0 {
		kv := object{}
		agyForEachBytes(step140, 1, func(entry []byte) {
			k := string(agyField(entry, 1))
			if k != "" {
				kv[k] = string(agyField(entry, 2))
			}
		})
		if len(kv) > 0 {
			args = kv
		}
	}
	if callID == "" && name == "" {
		return nil
	}

	toolStatus := "completed"
	switch status {
	case agyStatusPending, agyStatusRunning:
		toolStatus = "in_progress"
	case agyStatusCancelled, agyStatusError:
		toolStatus = "failed"
	case agyStatusWaiting:
		if name == "ask_question" {
			toolStatus = "waiting"
		}
	}

	res := agyField(step140, 2)
	resText := string(agyField(res, 1))
	if toolStatus == "failed" && resText == "" && len(errBytes) > 0 {
		resText = cmp.Or(string(agyField(errBytes, 2)), string(agyField(errBytes, 3)))
	}
	anyMsg := agyField(res, 6)
	typeURL := string(agyField(anyMsg, 1))
	anyVal := agyField(anyMsg, 2)

	update := object{
		"sessionUpdate": "tool_call",
		"toolCallId":    callID,
		"name":          name,
		"status":        toolStatus,
		"runtimeId":     "agy",
	}
	if args != nil {
		update["args"] = args
		update["rawInput"] = args
	}

	switch {
	case name == "edit_file" || name == "write_file" || typeURL == "type.googleapis.com/exa.cortex.core.tools.FileEdit":
		path := cmp.Or(stdio.Text(args["Path"]), stdio.Text(args["file_path"]), stdio.Text(args["path"]), string(agyField(anyVal, 2)))
		update["kind"] = "edit"
		update["title"] = agyRelativeTitle(cwd, path, name)
		if path != "" {
			update["locations"] = []any{object{"path": path}}
		}
		if toolStatus != "failed" {
			if patch, ins, del, ok := agyFileEditPatch(path, name, args, typeURL, anyVal); ok {
				update["toolFormat"] = "patch.v1"
				update["content"] = toolText(patch)
				update["rawOutput"] = object{"insertions": ins, "deletions": del, "fileCount": 1}
				break
			}
		}
		if resText != "" {
			update["content"] = toolText(resText)
			update["rawOutput"] = resText
		}

	case name == "read_file" || typeURL == "type.googleapis.com/exa.cortex.core.tools.ReadFile":
		path := cmp.Or(stdio.Text(args["Path"]), stdio.Text(args["file_path"]), stdio.Text(args["path"]), string(agyField(anyVal, 3)))
		update["kind"] = "read"
		update["title"] = agyRelativeTitle(cwd, path, name)
		if path != "" {
			update["locations"] = []any{object{"path": path}}
		}
		if resText != "" {
			update["rawOutput"] = resText
			update["content"] = toolText(resText)
			if mime := extractAGYImageNoticeMime(resText); mime != "" {
				update["mediaMime"] = mime
			}
		}

	case name == "run_command" || typeURL == "type.googleapis.com/exa.cortex.core.tools.RunCommand":
		cmd := cmp.Or(stdio.Text(args["CommandLine"]), stdio.Text(args["command"]), string(agyField(anyVal, 6)))
		update["kind"] = "execute"
		update["title"] = cmp.Or(cmd, "Run "+name)
		rawOut := object{}
		if resText != "" {
			rawOut["output"] = resText
			update["content"] = toolText(resText)
		}
		if typeURL == "type.googleapis.com/exa.cortex.core.tools.RunCommand" {
			if codeVal, ok := agyVarint(anyVal, 1); ok {
				rawOut["exit_code"] = int(int32(codeVal))
			} else if status == agyStatusDone {
				rawOut["exit_code"] = 0
			} else if status == agyStatusCancelled {
				rawOut["exit_code"] = -1
			}
		} else if status == agyStatusCancelled {
			rawOut["exit_code"] = -1
		}
		if len(rawOut) > 0 {
			update["rawOutput"] = rawOut
		}

	case name == "search_web":
		query := cmp.Or(stdio.Text(args["query"]), stdio.Text(args["Query"]))
		update["kind"] = "search"
		update["title"] = "Web search: " + query
		if resText != "" {
			update["rawOutput"] = resText
			update["content"] = toolText(resText)
		}

	case name == "grep_search" || name == "find_by_name":
		update["kind"] = "search"
		update["title"] = cmp.Or(stdio.Text(args["Query"]), stdio.Text(args["Pattern"]), "Run "+name)
		if resText != "" {
			update["rawOutput"] = resText
			update["content"] = toolText(resText)
		}

	case name == "list_dir":
		update["kind"] = "list_dir"
		update["title"] = cmp.Or(stdio.Text(args["DirectoryPath"]), stdio.Text(args["path"]), "Run "+name)
		if resText != "" {
			update["rawOutput"] = resText
			update["content"] = toolText(resText)
		}

	default:
		update["kind"] = "other"
		update["title"] = "Run " + name
		switch name {
		case "update_steps":
			update["toolFormat"] = "plan.steps.v1"
		case "ask_question":
			update["toolFormat"] = "question.draft.v1"
		}
		if resText != "" && name != "update_steps" && name != "update_focus" {
			update["content"] = toolText(resText)
			update["rawOutput"] = resText
		}
	}

	return update
}

func agyRelativeTitle(cwd, path, fallback string) string {
	if path == "" {
		return "Run " + fallback
	}
	if cwd != "" && filepath.IsAbs(path) && filepath.IsAbs(cwd) {
		if rel, err := filepath.Rel(cwd, path); err == nil && rel != "" && !strings.HasPrefix(rel, "..") {
			return "File " + filepath.ToSlash(rel)
		}
	}
	return "File " + filepath.ToSlash(path)
}

func agyFileEditPatch(path, name string, args object, typeURL string, anyVal []byte) (string, int, int, bool) {
	if typeURL == "type.googleapis.com/exa.cortex.core.tools.FileEdit" {
		if ops := agyFileEditOps(anyVal); len(ops) > 0 {
			patch, ins, del := timeline.UnifiedPatchOps(path, ops, agyDiffContextLines)
			if patch != "" {
				return patch, ins, del, true
			}
		}
	}
	if name == "write_file" {
		if written := stdio.Text(args["Content"]); written != "" {
			patch, ins, del := timeline.UnifiedPatch(path, "", written, agyDiffContextLines)
			if patch != "" {
				return patch, ins, del, true
			}
		}
	}
	return "", 0, 0, false
}

// agyFileEditOps extracts the pre-computed line-level diff stored in
// exa.cortex.core.tools.FileEdit (field 3 -> field 3 -> repeated line {1: text, 2: type}).
// Line types: 1 = insert, 2 = delete, 3 = equal.
func agyFileEditOps(fileEdit []byte) []timeline.DiffOp {
	diffMsg := agyField(fileEdit, 3)
	if len(diffMsg) == 0 {
		return nil
	}
	linesBlob := agyField(diffMsg, 3)
	if len(linesBlob) == 0 {
		return nil
	}
	var ops []timeline.DiffOp
	agyForEachBytes(linesBlob, 3, func(entry []byte) {
		lineType, ok := agyVarint(entry, 2)
		if !ok {
			return
		}
		text := string(agyField(entry, 1))
		switch lineType {
		case 1:
			ops = append(ops, timeline.DiffOp{Kind: timeline.DiffInsert, Text: text})
		case 2:
			ops = append(ops, timeline.DiffOp{Kind: timeline.DiffDelete, Text: text})
		case 3:
			ops = append(ops, timeline.DiffOp{Kind: timeline.DiffEqual, Text: text})
		}
	})
	// agy splits files with a trailing newline into a final empty line entry.
	// Trim that sentinel when it is a pure-insert create so line counts match
	// actual lines instead of over-counting by 1.
	if len(ops) > 1 && ops[len(ops)-1].Text == "" {
		last := ops[len(ops)-1].Kind
		allSame := true
		for _, op := range ops {
			if op.Kind != last {
				allSame = false
				break
			}
		}
		if allSame && (last == timeline.DiffInsert || last == timeline.DiffDelete) {
			ops = ops[:len(ops)-1]
		}
	}
	return ops
}

// agyNormalizeEditDiffBlocks converts ACP full-file diff blocks emitted by
// `agy acp` (live turns or ACP fallback replay) into compact unified diffs
// (patch.v1) with exact insertion/deletion counts.
func agyNormalizeEditDiffBlocks(update object, out object) bool {
	status := strings.ToLower(strings.TrimSpace(stdio.Text(update["status"])))
	if status == "failed" || status == "error" {
		return false
	}
	blocks := stdio.List(update["content"])
	if len(blocks) == 0 {
		return false
	}
	var patch strings.Builder
	var locations []any
	seen := make(map[string]bool)
	totalIns, totalDel := 0, 0
	for _, raw := range blocks {
		block := stdio.Map(raw)
		if block == nil || block["type"] != "diff" {
			continue
		}
		path := cmp.Or(stdio.Text(block["path"]), stdio.Text(block["filePath"]), stdio.Text(block["file_path"]))
		p, ins, del := timeline.UnifiedPatch(path, stdio.Text(block["oldText"]), stdio.Text(block["newText"]), agyDiffContextLines)
		if p == "" {
			continue
		}
		if path != "" && !seen[path] {
			locations = append(locations, object{"path": path})
			seen[path] = true
		}
		totalIns += ins
		totalDel += del
		patch.WriteString(p)
	}
	if patch.Len() == 0 {
		return false
	}
	update["toolFormat"] = "patch.v1"
	update["content"] = toolText(patch.String())
	if len(locations) > 0 {
		out["fileCount"] = len(locations)
	}
	if len(locations) > len(stdio.List(update["locations"])) {
		update["locations"] = locations
	}
	out["insertions"] = totalIns
	out["deletions"] = totalDel
	return true
}
