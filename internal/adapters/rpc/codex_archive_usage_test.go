package rpc

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func TestCodexArchiveUsageByTurn(t *testing.T) {
	home := t.TempDir()
	path := filepath.Join(home, "sessions", "2026", "12", "16", "rollout-2026-12-16T10-00-00-local.jsonl")
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	encoder := json.NewEncoder(file)
	row := func(kind string, body object) {
		t.Helper()
		if err := encoder.Encode(object{"type": kind, "payload": body}); err != nil {
			t.Fatal(err)
		}
	}
	usage := object{"input_tokens": 120, "cached_input_tokens": 11, "cache_write_input_tokens": 10, "output_tokens": 9, "reasoning_output_tokens": 2, "total_tokens": 129}
	snapshot := func(n int) {
		row("event_msg", object{"type": "token_count", "info": object{"last_token_usage": usage, "total_token_usage": object{"total_tokens": n}}})
	}
	charge := func(thread, id string, total int) {
		row("token_usage_record", object{"thread_id": thread, "turn_id": id, "response_id": "resp", "model": "native-model", "usage": usage, "thread_token_usage": object{"total_tokens": total}})
	}
	row("session_meta", object{"id": "local", "cwd": home})
	row("event_msg", object{"type": "task_started", "turn_id": "one"})
	charge("local", "one", 129)
	snapshot(129)
	row("session_meta", object{"id": "local", "cwd": home})
	charge("local", "one", 129)
	charge("local", "one", 258)
	snapshot(258)
	row("event_msg", object{"type": "task_complete", "turn_id": "one"})
	row("event_msg", object{"type": "task_started", "turn_id": "old"})
	row("turn_context", object{"turn_id": "old", "model": "legacy-model"})
	row("session_meta", object{"id": "local", "cwd": home})
	snapshot(258)
	snapshot(387)
	snapshot(387)
	row("event_msg", object{"type": "task_complete", "turn_id": "old"})
	charge("local", "reverted", 516)
	charge("other", "untrusted", 645)
	charge("local", "no-counter", 0)
	charge("local", "no-counter", 0)
	row("event_msg", object{"type": "task_started", "turn_id": "mixed"})
	snapshot(774)
	charge("local", "mixed", 774)
	row("event_msg", object{"type": "task_complete", "turn_id": "mixed"})
	row("event_msg", object{"type": "task_started", "turn_id": "mismatch"})
	row("event_msg", object{"type": "token_count", "turn_id": "old", "info": object{"last_token_usage": usage, "total_token_usage": object{"total_tokens": 903}}})
	row("event_msg", object{"type": "task_started", "turn_id": "stopped"})
	row("event_msg", object{"type": "turn_aborted", "turn_id": "stopped"})
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	thread := object{"id": "local", "cwd": home, "archiveHome": home, "path": path}
	turns := []object{{"id": "one"}, {"id": "old"}, {"id": "missing"}, {"id": "untrusted"}, {"id": "no-counter"}, {"id": "mixed"}, {"id": "mismatch"}}
	for range 2 {
		codexArchiveUsage(t.Context(), thread, turns)
		for i, want := range []int{2, 1, 0, 0, 1, 1, 0} {
			turn := turns[i]
			deltas, _ := turn["archiveUsage"].([]protocol.UsageDelta)
			if len(deltas) != want || turn["archiveUsageIncomplete"] != (want == 0) {
				t.Fatal(turn)
			}
			for _, d := range deltas {
				if d.ModelCalls != 1 || d.TotalTokens != 129 || d.InputTokens != 120 || d.CachedReadTokens != 11 || d.CacheCreationTokens != 10 || d.OutputTokens != 9 || d.ReasoningTokens != 2 {
					t.Fatal(d)
				}
			}
		}
		if turns[0]["archiveModel"] != "native-model" || turns[1]["archiveModel"] != "legacy-model" {
			t.Fatal(turns)
		}
	}
	stopped := []object{{"id": "stopped", "status": "interrupted"}, {"id": "unmatched", "status": "failed"}}
	codexArchiveUsage(t.Context(), thread, stopped)
	if stopped[0]["archiveUsageIncomplete"] != false || stopped[1]["archiveUsageIncomplete"] != true {
		t.Fatal("uncertain terminal must retain incomplete flag", stopped)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	codexArchiveUsage(ctx, thread, turns)
	if turns[0]["archiveUsage"] != nil || turns[0]["archiveUsageIncomplete"] != true {
		t.Fatal("cancelled scan retained a stale charge", turns[0])
	}
}

func TestCodexRejectsConflictingSessionMeta(t *testing.T) {
	home := t.TempDir()
	path := filepath.Join(home, "sessions", "rollout-2026-12-16T08-13-00-local.jsonl")
	thread := object{"archiveHome": home, "path": path, "id": "local", "cwd": home}
	meta := func(id, cwd string) string {
		row, err := json.Marshal(object{"type": "session_meta", "payload": object{"id": id, "cwd": cwd}})
		if err != nil {
			t.Fatal(err)
		}
		return string(row) + "\n"
	}
	header := meta("local", home)
	started := `{"type":"event_msg","payload":{"type":"task_started","turn_id":"one"}}` + "\n"
	for name, log := range map[string]string{
		"wrong ID":        header + started + header + meta("other", home),
		"wrong workspace": header + started + header + meta("local", t.TempDir()),
		"missing ID":      header + started + meta("", home),
		"missing cwd":     header + started + meta("local", ""),
		"late header":     started + header,
	} {
		t.Run(name, func(t *testing.T) {
			archiveFile(t, path, []byte(log))
			if _, err := codexRolloutTurns(t.Context(), thread, nil); err != protocol.ErrConflict {
				t.Fatalf("expected replay conflict, got %v", err)
			}
			turns := []object{{"id": "one", "status": "interrupted"}}
			codexArchiveUsage(t.Context(), thread, turns)
			if turns[0]["archiveUsageIncomplete"] != true || turns[0]["archiveUsage"] != nil {
				t.Fatalf("accepted usage from conflicting log: %v", turns)
			}
		})
	}
}

func TestCodexReplayPermissions(t *testing.T) {
	home := t.TempDir()
	path := filepath.Join(home, "sessions", "rollout-2026-12-16T08-13-00-local.jsonl")
	header, _ := json.Marshal(object{"type": "session_meta", "payload": object{"id": "local", "cwd": home}})
	body := `
{"type":"turn_context","payload":{"turn_id":"a","sandbox_policy":{"type":"workspace-write"},"approval_policy":"on-request","approvals_reviewer":"auto_review"}}
{"type":"turn_context","payload":{"turn_id":"a","thread_id":"foreign","sandbox_policy":{"type":"read-only"}}}
{"type":"event_msg","payload":{"type":"task_started","turn_id":"b"}}
{"type":"turn_context","payload":{"sandbox_policy":{"type":"workspace-write"},"approval_policy":"on-request"}}
{"type":"event_msg","payload":{"type":"turn_completed","turn_id":"b"}}
{"type":"turn_context","payload":{"turn_id":"c","sandbox_policy":{"type":"danger-full-access"},"approval_policy":"never"}}
{"type":"turn_context","payload":{"turn_id":"d","sandbox_policy":{"type":"read-only"},"approval_policy":"never","approvals_reviewer":"auto_review"}}
{"type":"turn_context","payload":{"turn_id":"e","sandbox_policy":{"type":"workspace-write"},"approval_policy":{"granular":{}}}}
`
	archiveFile(t, path+".zst", compressedFixture(t, string(header)+body+`{"type":`))
	var turns []object
	for _, id := range []string{"a", "b", "c", "d", "e", "missing"} {
		item := object{"type": "userMessage", "content": []any{archiveText(id)}}
		turns = append(turns, object{"id": id, "items": []any{item}})
	}
	thread := object{"archiveHome": home, "path": path, "cwd": home, "id": "local"}
	codexArchiveUsage(t.Context(), thread, turns)
	var replay archiveReplay
	replay.codexEvents(turns, 1)
	got := map[string]any{}
	for _, row := range replay.rows {
		params := row["params"].(object)
		meta := params["_meta"].(object)
		if params["update"].(object)["sessionUpdate"] == "user_message_chunk" {
			got[meta["promptId"].(string)] = meta["permission"]
		}
	}
	for id, want := range map[string]any{"a": "auto", "b": "workspace-write", "c": "danger-full-access", "d": "read-only", "e": "custom", "missing": nil} {
		if value, ok := got[id]; !ok || value != want {
			t.Fatalf("turn %s: got %v, want %v", id, value, want)
		}
	}
}

func TestCodexArchiveUsageRejectsOtherRollouts(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	write := func(folder, owner string) string {
		t.Helper()
		if err := os.MkdirAll(folder, 0700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(folder, "rollout-2026-12-16T08-13-00-local.jsonl")
		header, _ := json.Marshal(object{"type": "session_meta", "payload": object{"id": owner, "cwd": root}})
		charge, _ := json.Marshal(object{"type": "token_usage_record", "payload": object{"thread_id": "local", "turn_id": "live", "response_id": "resp", "usage": object{"input_tokens": 5, "output_tokens": 2, "total_tokens": 7}}})
		if err := os.WriteFile(path, append(append(header, '\n'), charge...), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	sibling := write(filepath.Join(outside, "sessions"), "local")
	other := write(filepath.Join(root, "sessions"), "another")
	escaped := filepath.Join(root, "sessions", "redirect")
	paths := []string{sibling, other, write(filepath.Join(root, "other"), "local"), filepath.Join(root, "sessions", "missing.jsonl")}
	if err := os.Symlink(filepath.Dir(sibling), escaped); err == nil {
		paths = append(paths, filepath.Join(escaped, filepath.Base(sibling)))
	}
	inside := filepath.Join(root, "sessions", "internal-redirect")
	if err := os.Symlink("../other", inside); err == nil {
		paths = append(paths, filepath.Join(inside, filepath.Base(sibling)))
	}
	for _, path := range paths {
		thread := object{"archiveHome": root, "path": path, "cwd": root, "id": "local"}
		turns := []object{{"id": "live", "items": []any{"preserve"}}}
		codexArchiveUsage(t.Context(), thread, turns)
		if turns[0]["archiveUsageIncomplete"] != true || turns[0]["archiveUsage"] != nil || len(turns[0]["items"].([]any)) != 1 {
			t.Fatal(path, turns)
		}
	}
}
