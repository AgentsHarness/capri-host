package rpc

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Return the old request on steer. The new request keeps streaming until
// cancelled, so finishing the Host turn on the first end_turn loses data.
func serveAGYPrompt(scanner *bufio.Scanner, out *json.Encoder, frame object, native string) {
	reply := func(id any, reason string) {
		out.Encode(object{"jsonrpc": "2.0", "id": id, "result": object{"stopReason": reason}})
	}
	text := func(f object) string {
		blocks := stdio.List(stdio.Map(f["params"])["prompt"])
		if len(blocks) != 1 {
			return ""
		}
		return stdio.Text(stdio.Map(blocks[0])["text"])
	}
	if text(frame) == "/compact" {
		usage := object{
			"sessionUpdate": "usage_update",
			"used":          497054,
			"size":          1048576,
			"_meta": object{
				"antigravity": object{
					"turnUsage": object{
						"inputTokens":      3621,
						"cachedReadTokens": 489033,
						"outputTokens":     4400,
						"totalTokens":      497054,
					},
				},
			},
		}
		out.Encode(object{"method": "session/update", "params": object{"sessionId": native, "update": usage}})
		reply(frame["id"], "end_turn")
		return
	}
	if text(frame) == "start" {
		usage := object{"sessionUpdate": "usage_update", "used": 491594, "size": 1048576}
		out.Encode(object{"method": "session/update", "params": object{"sessionId": native, "update": usage}})
	}
	pending := frame["id"]
	for scanner.Scan() {
		var req object
		if json.Unmarshal(scanner.Bytes(), &req) != nil || stdio.Map(req["params"])["sessionId"] != native {
			return
		}
		if req["method"] == "session/cancel" {
			reply(pending, "cancelled")
			return
		}
		if req["method"] != "session/prompt" {
			return
		}
		if text(req) == "reject" {
			out.Encode(object{"jsonrpc": "2.0", "id": req["id"], "error": object{"code": -32602, "message": "rejected"}})
			continue
		}
		if text(req) == "ack-new" {
			reply(req["id"], "end_turn")
			continue
		}
		reply(pending, "end_turn")
		pending = req["id"]
	}
}

func TestAGYHostSteerAndCompact(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cwd := t.TempDir()
	driver := &Driver{Kind: "agy", Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=agy", "CAPRI_TEST_AGY_OPS=1", "CAPRI_TEST_AGY_CWD=" + cwd}}
	host := runtime.New(runtime.Config{Dir: t.TempDir()}, driver)
	defer host.Shutdown()
	id, err := host.CreateSession(ctx, capri.SessionConfig{Cwd: cwd})
	if err != nil {
		t.Fatal(err)
	}
	events, unsubscribe := host.Subscribe()
	defer unsubscribe()
	send := func(text, behavior string) {
		t.Helper()
		opts := capri.PromptOpts{MessageID: text, Meta: object{"streamingBehavior": behavior}}
		if _, _, err := host.PromptWithOpts(ctx, id, []capri.ContentBlock{{"type": "text", "text": text}}, opts); err != nil {
			t.Fatal(err)
		}
	}
	send("start", "")
	send("reject", capri.FollowUp)
	cmd := protocol.QueueCommand{Action: "interject", ID: "reject"}
	if err := host.ControlQueue(ctx, id, cmd); !errors.Is(err, protocol.ErrConflict) {
		t.Fatal(err)
	}
	if rows := host.QueueStatus(id)["entries"].([]any); len(rows) != 1 || rows[0].(object)["text"] != "reject" {
		t.Fatal(rows)
	}
	cmd.NewText = "ack-old"
	if err := host.ControlQueue(ctx, id, cmd); err != nil {
		t.Fatal(err)
	}
	send("ack-new", capri.Steer)
	if !host.SessionStateOf(id).Busy {
		t.Fatal("steer ended active turn")
	}
	if _, err := host.CompactSession(ctx, id, ""); !errors.Is(err, protocol.ErrBusy) {
		t.Fatal(err)
	}
	host.CancelWithMeta(id, nil)
	var delivered []string
loop:
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case e := <-events:
			switch e["type"] {
			case "session_interjection":
				delivered = append(delivered, e["params"].(object)["text"].(string))
			case "error":
				t.Fatal(e)
			case "done":
				if e["stopReason"] != "cancelled" || !slices.Equal(delivered, []string{"ack-old", "ack-new"}) {
					t.Fatal(e, delivered)
				}
				break loop
			}
		}
	}
	if _, err := host.CompactSession(ctx, id, "custom"); !errors.Is(err, protocol.ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := host.CompactSession(ctx, id, ""); err != nil {
		t.Fatal(err)
	}
	var startedPct, beforeTok, afterTok int64
	var sawCompactDone, sawClearedUsage bool
compactEvents:
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case e := <-events:
			switch e["type"] {
			case "auto_compact_started":
				upd := e["update"].(map[string]any)
				startedPct, _ = upd["percentage"].(int64)
			case "usage":
				if e["used"] == (*int64)(nil) && e["size"] == int64(1048576) {
					if delta, ok := e["usage"].(*protocol.UsageDelta); ok && delta.TotalTokens == 497054 {
						sawClearedUsage = true
					}
				}
			case "auto_compact_completed":
				upd := e["update"].(map[string]any)
				beforeTok, _ = upd["tokens_before"].(int64)
				afterTok, _ = upd["tokens_after"].(int64)
				sawCompactDone = true
				break compactEvents
			}
		}
	}
	if !sawCompactDone || !sawClearedUsage || startedPct != 47 || beforeTok != 491594 || afterTok != 0 {
		t.Fatalf("unexpected compact events: done=%v cleared=%v pct=%d before=%d after=%d", sawCompactDone, sawClearedUsage, startedPct, beforeTok, afterTok)
	}
	if info := host.SessionInfo(id); info.ContextUsed != 0 || info.ContextSize != 1048576 {
		t.Fatal(info)
	}
	page, err := host.SessionUpdates(ctx, id, cwd)
	if err != nil || len(page.PromptStarts) != 3 {
		t.Fatal(page.PromptStarts, err)
	}
}

const agyDeleteID = "7fa228f6-693c-454e-8802-70b275514b01"

func serveAGYDelete() {
	if !slices.Equal(os.Args[1:], []string{"conversations", "clean", "-y", agyDeleteID}) {
		os.Exit(2)
	}
	if os.Getenv("CAPRI_TEST_AGY_DELETE") == "noop" {
		return
	}
	db, err := sql.Open("sqlite3", "conversation_summaries.db")
	if err != nil {
		os.Exit(3)
	}
	defer db.Close()
	if _, err := db.Exec("DELETE FROM conversation_summaries WHERE conversation_id=?", agyDeleteID); err != nil {
		os.Exit(4)
	}
}

func TestAGYLocalTitleAndVerifiedDelete(t *testing.T) {
	home, cwd := t.TempDir(), t.TempDir()
	t.Setenv("USERPROFILE", home)
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	uri := url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(cwd), "/")}
	raw, _ := json.Marshal([]string{uri.String()})
	run := fixtureDB(t, filepath.Join(home, ".gemini", "antigravity-cli", "conversation_summaries.db"))
	run(`CREATE TABLE conversation_summaries(conversation_id, workspace_uris, title, preview, last_modified_time, step_count, parent_conversation_id, nesting_depth, app_data_dir)`)
	run(`INSERT INTO conversation_summaries VALUES(?,?,'native','example','',1,'',0,'antigravity-cli')`, agyDeleteID, string(raw))
	cfg := runtime.Config{Dir: t.TempDir()}
	open := func(mode string) *Driver {
		return &Driver{Kind: "agy", Bin: bin, Env: []string{"HOME=" + home, "CAPRI_TEST_RPC_CHILD=agy", "CAPRI_TEST_AGY_DELETE=" + mode}}
	}
	driver := open("noop")
	id := driver.ArchiveID(agyDeleteID)
	host := runtime.New(cfg, driver)
	defer func() { host.Shutdown() }()
	ctx := t.Context()
	if _, _, _, err := host.ListSessions(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := host.RenameSession(ctx, id, "My project"); err != nil {
		t.Fatal(err)
	}
	req := capri.ArchiveChange{RuntimeID: "agy", SessionID: id, Cwd: cwd, Action: capri.DeleteVisibleSession}
	if _, err := host.ChangeArchive(ctx, req); err == nil {
		t.Fatal("CLI kept the native record")
	}
	host.Shutdown()
	driver = open("delete")
	host = runtime.New(cfg, driver)
	hits, err := host.SearchHistory(ctx, capri.NativeSearchRequest{RuntimeID: "agy", Query: "PROJECT"})
	if err != nil || len(hits) != 1 || hits[0].Summary != "My project" {
		t.Fatal(hits, err)
	}
	source := protocol.HistorySource{ID: id, NativeID: agyDeleteID, Cwd: t.TempDir()}
	if err := driver.DeleteNative(ctx, source); !errors.Is(err, protocol.ErrConflict) {
		t.Fatal(err)
	}
	source.NativeID = "--older-than"
	if err := driver.DeleteNative(ctx, source); !errors.Is(err, protocol.ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := host.ChangeArchive(ctx, req); err != nil || host.SessionStateOf(id) != nil {
		t.Fatal(err)
	}
}
