package rpc

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func TestCodexReplayAfterRepeatedReverts(t *testing.T) {
	home := t.TempDir()
	d := &Driver{Kind: "codex", Env: []string{"CODEX_HOME=" + home, "CODEX_SQLITE_HOME=" + home}}
	var base string
	for i, id := range []string{"main", "second", "third", "fourth"} {
		stem := "main"
		if i > 0 {
			stem += "_" + id
		}
		name := fmt.Sprintf("rollout-2026-12-18T10-00-0%d-%s.jsonl", i, stem)
		log := fmt.Sprintf(`{"type":"session_meta","payload":{"id":"main","cwd":%q,"source":"cli"%s}}
{"type":"event_msg","payload":{"type":"user_message","turn_id":%q,"message":"kept-%s"}}
`, home, base, id, id)
		base = fmt.Sprintf(`,"history_base":{"thread_id":%q,"end_byte_offset":%d}`, id, len(log))
		if i < 3 {
			log += `{"type":"event_msg","payload":{"type":"user_message","message":"discarded"}}` + "\n"
		}
		if i == 1 {
			archiveFile(t, filepath.Join(home, "archived_sessions", name+".zst"), compressedFixture(t, log))
		} else {
			archiveFile(t, filepath.Join(home, "sessions", name), []byte(log))
		}
	}
	raw := readFixture(t, d, "kept-fourth")
	last := -1
	for _, text := range []string{"kept-main", "kept-second", "kept-third", "kept-fourth"} {
		pos := strings.Index(raw, text)
		if pos <= last || strings.Count(raw, text) != 1 {
			t.Fatalf("expected %q once in order: %s", text, raw)
		}
		last = pos
	}
	if strings.Contains(raw, "discarded") {
		t.Fatal(raw)
	}
}

func TestCodexHistoryBaseChecksOwner(t *testing.T) {
	home := t.TempDir()
	path := filepath.Join(home, "sessions", "rollout-2026-12-18T10-00-00-parent_segment.jsonl")
	log := fmt.Sprintf(`{"type":"session_meta","payload":{"id":"parent","cwd":%q}}
{"type":"event_msg","payload":{"type":"user_message","turn_id":"one","message":"hello"}}
`, home)
	archiveFile(t, path, []byte(log))
	base := historyBase{ThreadID: "parent", RolloutID: "segment", End: int64(len(log))}
	if turns, err := base.prefix(t.Context(), home, 0); err != nil || len(turns) != 1 {
		t.Fatal(turns, err)
	}
	base.ThreadID = "other"
	if _, err := base.prefix(t.Context(), home, 0); !errors.Is(err, protocol.ErrConflict) {
		t.Fatal("missing segment for requested owner", err)
	}
	archiveFile(t, path, []byte(strings.Replace(log, "parent", "other", 1)))
	base = historyBase{ThreadID: "segment", End: base.End}
	if _, err := base.prefix(t.Context(), home, 0); !errors.Is(err, protocol.ErrConflict) {
		t.Fatal("mismatched session header", err)
	}
}

func TestCodexProjectedTurnsAfterRevert(t *testing.T) {
	home := t.TempDir()
	thread := codexThread{id: "main", path: filepath.Join(home, "sessions", "rollout-2026-12-18T10-00-00-main_latest.jsonl")}
	archiveFile(t, thread.path, []byte("{}\n"))
	hist := fixtureDB(t, filepath.Join(home, "thread_history_1.sqlite"))
	hist("CREATE TABLE thread_history_projection_state(thread_id,next_rollout_byte_offset)")
	hist("INSERT INTO thread_history_projection_state VALUES ('main',3),('latest',3)")
	hist("CREATE TABLE thread_turns(thread_id,turn_id,rollout_ordinal,status,error_json,started_at,completed_at,duration_ms)")
	hist("CREATE TABLE thread_items(thread_id,turn_id,rollout_ordinal,item_json,started_at_ms,completed_at_ms)")
	hist(`INSERT INTO thread_turns VALUES ('main','discarded',0,'completed',NULL,10,11,1000),
 ('latest','kept',1,'completed',NULL,20,21,1000)`)
	turns, err := codexProjectedTurns(t.Context(), home, thread)
	if err != nil || len(turns) != 1 || turns[0]["id"] != "kept" {
		t.Fatal(turns, err)
	}
	hist("UPDATE thread_history_projection_state SET next_rollout_byte_offset=1 WHERE thread_id='latest'")
	if turns, err := codexProjectedTurns(t.Context(), home, thread); err != nil || len(turns) != 0 {
		t.Fatal("stale projection", turns, err)
	}
}
