package rpc

import (
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/klauspost/compress/zstd"
)

func fixtureDB(t *testing.T, path string) func(string, ...any) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	run := func(query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(query, args...); err != nil {
			t.Fatal(err)
		}
	}
	run("PRAGMA journal_mode=WAL")
	return run
}

func compressedFixture(t *testing.T, s string) []byte {
	t.Helper()
	writer, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	return writer.EncodeAll([]byte(s), nil)
}

func archiveFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func readFixture(t *testing.T, d *Driver, title string) string {
	t.Helper()
	list, err := d.ArchiveSessions(t.Context())
	if err != nil || len(list) != 1 || list[0].Title != title {
		t.Fatal(list, err)
	}
	source := list[0].HistorySource
	history, err := d.Replay(t.Context(), source)
	if err != nil || len(history) == 0 || d.client != nil {
		t.Fatal(err, len(history))
	}
	source.Cwd = t.TempDir()
	if _, err := d.Replay(t.Context(), source); !errors.Is(err, protocol.ErrConflict) {
		t.Fatal("accepted unrelated workspace", err)
	}
	data, err := json.Marshal(history)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestCodexNativeStorage(t *testing.T) {
	home := t.TempDir()
	dir := t.TempDir()
	d := &Driver{Kind: "codex", Bin: filepath.Join(home, "missing"), Env: []string{"CODEX_HOME=" + home, "CODEX_SQLITE_HOME=" + dir}}
	path := filepath.Join(home, "sessions", "2026", "01", "01", "rollout-2026-01-01T00-00-00-main.jsonl")
	log := fmt.Sprintf(`{"type":"session_meta","payload":{"id":"main","cwd":%q,"source":"cli"}}
{"type":"event_msg","payload":{"type":"task_started","turn_id":"one","started_at":15}}
{"type":"response_item","payload":{"type":"message","text":"private"}}
{"type":"event_msg","payload":{"type":"item_completed","started_at_ms":15000,"completed_at_ms":15500,"item":{"id":"r","type":"Reasoning","summary_text":["summary"]}}}
{"type":"event_msg","payload":{"type":"item_completed","item":{"id":"m1","type":"UserMessage","content":[{"type":"text","text":"hello"}]}}}
{"type":"session_meta","payload":{"id":"main","cwd":%q,"source":"vscode"}}
{"type":"event_msg","payload":{"type":"agent_message","message":"fallback"}}
{"type":"event_msg","payload":{"type":"item_completed","item":{"id":"m2","type":"AgentMessage","content":[{"type":"Text","text":"fallback"}]}}}
{"type":"event_msg","payload":{"type":"task_complete","completed_at":15,"duration_ms":750}}
{"type":`, home, home)
	archiveFile(t, path+".zst", compressedFixture(t, log))
	if raw := readFixture(t, d, "hello"); strings.Count(raw, "fallback") != 1 || strings.Contains(raw, "private") ||
		!strings.Contains(raw, `"elapsed_ms":750`) ||
		!strings.Contains(raw, `"thoughtStartMs":15000`) || !strings.Contains(raw, `"thoughtEndMs":15500`) {
		t.Fatal(raw)
	}
	state := fixtureDB(t, filepath.Join(dir, "state_5.sqlite"))
	state("CREATE TABLE threads(id,cwd,rollout_path,name,preview,created_at,updated_at,archived,source,attached_thread_parent_id)")
	state(`INSERT INTO threads VALUES ('main',?,?,'named','hello',10,20,0,'vscode',NULL),
 ('child',?,?,'hidden','child',10,20,0,'cli','main'),('old',?,?,'hidden','old',10,20,1,'cli',NULL),
 ('internal',?,?,'hidden','other',10,20,0,'internal',NULL)`, home, path, home, path, home, path, home, path)
	if raw := readFixture(t, d, "named"); !strings.Contains(raw, "fallback") {
		t.Fatal(raw)
	}
	hist := fixtureDB(t, filepath.Join(dir, "thread_history_1.sqlite"))
	hist("CREATE TABLE thread_turns(thread_id,turn_id,rollout_ordinal,status,error_json,started_at,completed_at,duration_ms)")
	hist("CREATE TABLE thread_items(thread_id,turn_id,rollout_ordinal,item_json,started_at_ms,completed_at_ms)")
	hist("INSERT INTO thread_turns VALUES ('main','one',0,'inProgress',NULL,10,NULL,NULL)")
	hist(`INSERT INTO thread_items VALUES ('main','one',2,'{"id":"r","type":"reasoning","summary":["a","b"]}',1797531686621,1797531686623),
 ('main','one',3,'{"id":"s","type":"reasoning","summary":["legacy"]}',NULL,1797531809997)`)
	hist(`INSERT INTO thread_items VALUES ('main','one',1,'{"type":"agentMessage","text":"projected"}',12000,NULL),
 ('main','one',0,'{"type":"userMessage","content":[{"type":"text","text":"question"}]}',11000,NULL)`)
	raw := readFixture(t, d, "named")
	if strings.Count(raw, `"thoughtStartMs"`) != 2 || strings.Count(raw, `"thoughtStartMs":1797531686621`) != 2 || strings.Count(raw, `"thoughtEndMs":1797531686623`) != 2 {
		t.Fatal(raw)
	}
	if !strings.Contains(raw, "question") || strings.Index(raw, "question") >= strings.Index(raw, "projected") || !strings.Contains(raw, `"stop_reason":"incomplete"`) || strings.Contains(raw, "fallback") {
		t.Fatal(raw)
	}
	hist("CREATE TABLE thread_history_projection_state(thread_id,next_rollout_byte_offset)")
	hist("INSERT INTO thread_history_projection_state VALUES('main',5)")
	archiveFile(t, path, []byte(log))
	if raw := readFixture(t, d, "named"); !strings.Contains(raw, "fallback") {
		t.Fatal(raw)
	}
}

func TestDSHNativeStorage(t *testing.T) {
	home := t.TempDir()
	d := &Driver{Kind: "dsh", Bin: filepath.Join(home, "missing"), Env: []string{"DSH_HOME=" + home}}
	dir := filepath.Join(home, "sessions", "project")
	header := fmt.Sprintf(`{"type":"session","id":"main","version":4,"cwd":%q,"createdAt":10}`+"\n", home)
	image := []byte("image")
	digest := fmt.Sprintf("%x", sha256.Sum256(image))
	archiveFile(t, filepath.Join(home, "attachments", "v1", "objects", digest[:2], digest), image)
	log := fmt.Sprintf(`{"type":"turn/start","time":10,"data":{"turn":1}}
{"type":"user/message","time":11,"data":{"source":{"kind":"system"},"content":[{"type":"text","text":"private"}]}}
{"type":"user/message","time":12,"data":{"source":{"kind":"user"},"id":"u","content":[{"type":"text","text":"hello"},{"type":"image","attachment":{"attachmentId":"sha256:%s","mediaType":"image/png","bytes":5}}]}}
{"type":"tool/result","time":13,"data":{"message":{"role":"user","content":[{"type":"tool-result","toolCallId":"a","content":[{"type":"text","text":"legacy"}]}]}}}
{"type":"tool/result","time":14,"data":{"message":{"role":"tool","toolCallId":"b","content":[{"type":"text","text":"current"}]}}}
{"type":"assistant/message","time":15,"data":{"message":{"id":"m","content":[{"type":"reasoning","text":"summary"},{"type":"reasoning","text":"untimed"},{"type":"text","text":"answer"}]},"stream":[{"type":"chunk","time":12,"chunk":{"type":"block-start","index":0,"blockType":"reasoning"}},{"type":"chunk","time":14,"chunk":{"type":"block-end","index":0,"block":{"type":"reasoning","text":"summary","signature":"private"}}},{"type":"chunk","time":15,"chunk":{"type":"block-end","index":1,"block":{"type":"reasoning","text":"untimed"}}}]}}
{"type":"turn/end","time":16,"data":{"reason":{"kind":"end_turn"}}}
`, digest)
	archiveFile(t, filepath.Join(dir, "main", "session.v4.jsonl.zstd"), append(compressedFixture(t, header), compressedFixture(t, log)...))
	archiveFile(t, filepath.Join(dir, "main", "session.jsonl"), []byte(header))
	archiveFile(t, filepath.Join(dir, "child", "session.jsonl"), []byte(strings.Replace(header, `"main"`, `"child","origin":"subagent"`, 1)+log))
	archiveFile(t, filepath.Join(dir, "wrong", "session.jsonl"), []byte(header+log))
	raw := readFixture(t, d, "hello")
	for _, want := range []string{"legacy", "current", "answer", "aW1hZ2U=", "branchEntryId"} {
		if !strings.Contains(raw, want) {
			t.Fatal(want, raw)
		}
	}
	if strings.Contains(raw, "private") || strings.Count(raw, "agent_thought_chunk") != 2 ||
		strings.Count(raw, "thoughtStartMs") != 1 || strings.Count(raw, "thoughtEndMs") != 1 ||
		!strings.Contains(raw, `"thoughtStartMs":12`) || !strings.Contains(raw, `"thoughtEndMs":14`) ||
		!strings.Contains(raw, "m:reasoning:0") || !strings.Contains(raw, "m:reasoning:1") || !strings.Contains(raw, "untimed") {
		t.Fatal(raw)
	}
	cache := fmt.Sprintf(`{"record":{"identity":{"createdAt":10,"formatVersion":4,"cwd":%q},"rows":{"title":{"val":"cached"}}}}`, home)
	archiveFile(t, filepath.Join(home, "storages", "session_projcache", "sessions", "main.json"), []byte(cache))
	readFixture(t, d, "cached")
}

func TestDSHReplayFailure(t *testing.T) {
	home := t.TempDir()
	driver := &Driver{Kind: "dsh", Env: []string{"DSH_HOME=" + home}}
	log := fmt.Sprintf(`{"type":"session","id":"main","version":4,"cwd":%q,"createdAt":10}
{"type":"turn/start","time":1000,"data":{"turn":1}}
{"type":"turn/end","time":1365000,"data":{"reason":{"kind":"error","error":{"message":"request failed: token=secret","stack":"private"}}}}
{"type":"turn/start","time":1365100,"data":{"turn":2}}
{"type":"turn/end","time":1365200,"data":{"reason":{"kind":"error"}}}
`, home)
	archiveFile(t, filepath.Join(home, "sessions", "project", "main", "session.jsonl"), []byte(log))
	rows, err := driver.Replay(t.Context(), protocol.HistorySource{ID: driver.ArchiveID("main"), NativeID: "main", Cwd: home})
	if err != nil || len(rows) != 2 {
		t.Fatal(rows, err)
	}
	first := rows[0]["params"].(object)["update"].(object)
	if first["stop_reason"] != "error" || first["elapsed_ms"] != float64(1364000) || first["agent_result"] != "request failed: token=***" {
		t.Fatal(first)
	}
	second := rows[1]["params"].(object)["update"].(object)
	if second["stop_reason"] != "error" || second["agent_result"] != nil {
		t.Fatal(second)
	}
}

func TestDSHViewerDelivery(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("Node.js is required for the Cordis fixture")
	}
	home := t.TempDir()
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte("image")))
	path := filepath.Join(home, "attachments", "v1", "objects", digest[:2], digest)
	archiveFile(t, path, []byte("image"))
	fixture := `
import { registerAutomation } from './harness_automation.mjs'
const agent = { id: 'session' }
const callbacks = {}, deliveries = []
const ctx = { on: (event, fn) => { callbacks[event] = fn }, get: key => key === 'sessionController' ? {} : undefined }
registerAutomation(ctx, {}, async frame => { if (frame.method === '_capri/delivery') deliveries.push(frame.params) })
function claim(source, content) {
  callbacks['agent/inbox/claimed']({ agent, turn: 1, message: { id: 'native-message', source, content } })
}
claim({ kind: 'user' }, [{ type: 'text', text: 'local ACP input' }])
claim({ kind: 'schedule' }, [{ type: 'text', text: '[SCHEDULE CHANGE] event' }])
claim({ kind: 'user', principal: { kind: 'share-viewer', subject: 'private' } }, [
  { type: 'image', attachment: { attachmentId: 'sha256:' + process.argv[1], bytes: 5, mediaType: 'image/png' } },
  { type: 'file', attachment: { name: 'document.txt' } },
])
process.stdout.write(JSON.stringify(deliveries))`
	raw, err := exec.CommandContext(t.Context(), node, "--input-type=module", "-e", fixture, digest).CombinedOutput()
	var rows []object
	if err != nil || json.Unmarshal(raw, &rows) != nil || len(rows) != 1 || strings.Contains(string(raw), "private") {
		t.Fatalf("delivery scope: %s %v", raw, err)
	}
	var prompt *protocol.Prompt
	driver := &Driver{Kind: "dsh", Env: []string{"DSH_HOME=" + home}}
	p := peer{driver: driver, sink: protocol.Sink{Emit: func(event protocol.Event) { prompt = event.Submission }}}
	p.acpEvent("_capri/delivery", rows[0], nil)
	if prompt == nil || prompt.ID != "native-message" || len(prompt.Blocks) != 2 || prompt.Blocks[0]["data"] != "aW1hZ2U=" || prompt.Blocks[1]["text"] != "[文件：document.txt]" {
		t.Fatal(prompt)
	}
	archiveFile(t, path, []byte("other"))
	p.acpEvent("_capri/delivery", rows[0], nil)
	if prompt.Blocks[0]["type"] != "text" || prompt.Blocks[0]["data"] != nil {
		t.Fatal("attachment digest mismatch was ignored")
	}
}

func TestDSHSegmentStorage(t *testing.T) {
	home := t.TempDir()
	d := &Driver{Kind: "dsh", Bin: filepath.Join(home, "missing"), Env: []string{"DSH_HOME=" + home}}
	run := fixtureDB(t, filepath.Join(home, dshDB))
	run("CREATE TABLE sessions(session_id,header,head_segment_id)")
	run("CREATE TABLE session_events(session_id,seq,type,time,codec,data)")
	run("CREATE VIEW session_summary AS SELECT session_id,max(time) last_event_time FROM session_events GROUP BY session_id")
	header := fmt.Sprintf(`{"id":"main","cwd":%q,"version":4,"createdAt":1}`, home)
	run("INSERT INTO sessions VALUES('main',?,42)", header)
	message := `{"source":{"kind":"user"},"content":[{"type":"text","text":"hello"}]}`
	run("INSERT INTO session_events VALUES('main',1,'user/message',2,1,?)", compressedFixture(t, message))
	readFixture(t, d, "hello")
	run("CREATE TABLE cold_segments(segment_id,archive,sha256,bytes)")
	cold := compressedFixture(t, header+"\n"+`{"type":"user/message","time":2,"data":`+message+"}\n")
	archiveFile(t, filepath.Join(home, dshDB+".cold", "cold.jsonl.zst"), cold)
	run("INSERT INTO cold_segments VALUES(42,'cold',?,?)", fmt.Sprintf("%x", sha256.Sum256(cold)), len(cold))
	run("UPDATE session_events SET codec=254,data=x''")
	readFixture(t, d, "hello")
}
