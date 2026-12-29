package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestAGYMCPListAndManage(t *testing.T) {
	home := t.TempDir()
	t.Setenv("USERPROFILE", home)
	cfgDir := filepath.Join(home, ".gemini", "config")
	if err := os.MkdirAll(cfgDir, 0700); err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(cfgDir, "mcp_config.json")
	if err := os.WriteFile(cfgPath, []byte(`{
		"mcpServers": {
			"api": {
				"serverUrl": "https://user:secret@example.com/mcp?token=abc",
				"headers": {"Authorization": "Bearer supersecret"},
				"disabled": false
			},
			"demo": {
				"command": "/usr/local/bin/demo-mcp",
				"args": ["--flag"],
				"env": {"API_KEY": "hidden-value"},
				"disabled": true
			}
		}
	}`), 0600); err != nil {
		t.Fatal(err)
	}
	trace := filepath.Join(t.TempDir(), "args.txt")
	bin := filepath.Join(t.TempDir(), "agy")
	script := "#!/bin/sh\nprintf '%s\\n' \"$@\" > " + trace + "\n"
	if err := os.WriteFile(bin, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	driver := &Driver{Kind: "agy", Bin: bin, Env: []string{"HOME=" + home}}
	caps := driver.Info().Capabilities
	if !caps[capri.CatalogMcp] || !caps[capri.CatalogMcpManage] {
		t.Fatalf("missing agy mcp capabilities: %v", caps)
	}
	if !caps[capri.LiveTaskCensus] || !caps[capri.SubagentReuse] {
		t.Fatalf("missing agy live activity capabilities: %v", caps)
	}
	src := protocol.HistorySource{ID: "agy_test", NativeID: "same-id", Cwd: t.TempDir()}

	raw, err := driver.agyMCPList(t.Context(), src, nil)
	if err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(raw)
	text := string(encoded)
	for _, secret := range []string{"secret", "supersecret", "hidden-value", "token=abc"} {
		if strings.Contains(text, secret) {
			t.Fatalf("mcp list leaked secret %q: %s", secret, text)
		}
	}
	rows, ok := raw.([]object)
	if !ok || len(rows) != 2 {
		t.Fatalf("unexpected rows: %#v", raw)
	}
	if rows[0]["name"] != "api" || rows[0]["status"] != "configured" || rows[0]["source"] != "http · https://example.com/mcp" {
		t.Fatalf("unexpected api row: %#v", rows[0])
	}
	if rows[1]["name"] != "demo" || rows[1]["status"] != "disabled" || rows[1]["source"] != "stdio · demo-mcp" {
		t.Fatalf("unexpected demo row: %#v", rows[1])
	}

	if _, err := driver.agyMCPManage(t.Context(), src, json.RawMessage(`{"action":"toggle","name":"demo","enabled":true}`)); err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(trace)
	if strings.TrimSpace(string(got)) != "mcp\nenable\ndemo" {
		t.Fatalf("unexpected enable argv: %q", string(got))
	}

	if _, err := driver.agyMCPManage(t.Context(), src, json.RawMessage(`{"action":"add","name":"fs","command":"npx","args":["-y","server"],"env":{"TOKEN":"1"}}`)); err != nil {
		t.Fatal(err)
	}
	got, _ = os.ReadFile(trace)
	want := "mcp\nadd\n--type\nstdio\n--env\nTOKEN=1\nfs\n--\nnpx\n-y\nserver"
	if strings.TrimSpace(string(got)) != want {
		t.Fatalf("unexpected add argv:\ngot:  %q\nwant: %q", strings.TrimSpace(string(got)), want)
	}

	if _, err := driver.agyMCPManage(t.Context(), src, json.RawMessage(`{"action":"add","name":"remote","url":"https://example.com/mcp","headers":{"Authorization":"Bearer x"}}`)); err != nil {
		t.Fatal(err)
	}
	got, _ = os.ReadFile(trace)
	want = "mcp\nadd\n--type\nhttp\n--header\nAuthorization: Bearer x\nremote\nhttps://example.com/mcp"
	if strings.TrimSpace(string(got)) != want {
		t.Fatalf("unexpected http add argv:\ngot:  %q\nwant: %q", strings.TrimSpace(string(got)), want)
	}

	if _, err := driver.agyMCPManage(t.Context(), src, json.RawMessage(`{"action":"remove","name":"fs"}`)); err != nil {
		t.Fatal(err)
	}
	got, _ = os.ReadFile(trace)
	if strings.TrimSpace(string(got)) != "mcp\nremove\nfs" {
		t.Fatalf("unexpected remove argv: %q", string(got))
	}

	for _, bad := range []string{
		`{"action":"remove","name":"-flag"}`,
		`{"action":"remove","name":"a/b"}`,
		`{"action":"add","name":"x","url":"ftp://example.com"}`,
		`{"action":"add","name":"x","url":"https://u:p@example.com/mcp"}`,
		`{"action":"add","name":"x","command":"echo","url":"https://example.com/mcp"}`,
		`{"action":"toggle","name":"x","enabled":"yes"}`,
	} {
		if _, err := driver.agyMCPManage(t.Context(), src, json.RawMessage(bad)); !errors.Is(err, protocol.ErrInvalid) {
			t.Fatalf("expected ErrInvalid for %s, got %v", bad, err)
		}
	}
}

func TestAGYMCPListEmptyFile(t *testing.T) {
	home := t.TempDir()
	t.Setenv("USERPROFILE", home)
	cfgDir := filepath.Join(home, ".gemini", "config")
	if err := os.MkdirAll(cfgDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cfgDir, "mcp_config.json"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	driver := &Driver{Kind: "agy", Env: []string{"HOME=" + home}}
	raw, err := driver.agyMCPList(t.Context(), protocol.HistorySource{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rows, ok := raw.([]object); !ok || len(rows) != 0 {
		t.Fatalf("expected empty slice, got %#v", raw)
	}
}

func TestAGYFullTextHistorySearch(t *testing.T) {
	home := t.TempDir()
	t.Setenv("USERPROFILE", home)
	root := filepath.Join(home, ".gemini", "antigravity-cli")
	liveID := "11111111-2222-3333-4444-555555555555"
	logDir := filepath.Join(root, "brain", liveID, ".system_generated", "logs")
	if err := os.MkdirAll(logDir, 0700); err != nil {
		t.Fatal(err)
	}
	cwd := t.TempDir()
	uri := url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(cwd), "/")}
	raw, _ := json.Marshal([]string{uri.String()})
	run := fixtureDB(t, filepath.Join(root, "conversation_summaries.db"))
	run(`CREATE TABLE conversation_summaries(conversation_id,workspace_uris,title,preview,last_modified_time,step_count,parent_conversation_id,nesting_depth,app_data_dir)`)
	run(`CREATE TABLE conversations_fts(conversation_id,chunk_index,step_count,archived,user_body,agent_body)`)
	run(`INSERT INTO conversation_summaries VALUES
		('indexed-id', ?1, 'Summary', 'preview', '2026-12-24 06:00:00+00:00', 5, '', 0, 'antigravity-cli'),
		(?2, ?1, 'Live session', 'first', '2026-12-25 06:00:00+00:00', 10, '', 0, 'antigravity-cli')`, string(raw), liveID)
	run(`INSERT INTO conversations_fts VALUES
		('indexed-id', 0, 5, 0, '我们正在讨论用量面板的设计', 'AlphaToken is in the assistant reply'),
		(?1, 0, 2, 0, 'old turn', 'old reply')`, liveID)
	transcript := strings.Join([]string{
		`{"type":"USER_INPUT","content":"<USER_REQUEST>\n查找实时历史关键字\n</USER_REQUEST>\n<ADDITIONAL_METADATA>ignored_meta</ADDITIONAL_METADATA>"}`,
		`{"type":"PLANNER_RESPONSE","thinking":"secret_thinking_only","content":"Here is LiveReplyToken in transcript."}`,
		`{"type":"GENERIC","content":"ignored_tool_output"}`,
	}, "\n")
	if err := os.WriteFile(filepath.Join(logDir, "transcript.jsonl"), []byte(transcript), 0600); err != nil {
		t.Fatal(err)
	}

	driver := &Driver{Kind: "agy", Env: []string{"HOME=" + home}}
	// CJK match inside conversations_fts user_body
	hits, err := driver.SearchHistory(t.Context(), "用量面板", 10, nil)
	if err != nil || len(hits) != 1 || hits[0].NativeID != "indexed-id" || !strings.Contains(hits[0].Snippet, "用量面板") {
		t.Fatalf("CJK FTS search failed: %#v %v", hits, err)
	}
	// ASCII case-insensitive match inside conversations_fts agent_body
	hits, err = driver.SearchHistory(t.Context(), "alphatoken", 10, nil)
	if err != nil || len(hits) != 1 || hits[0].NativeID != "indexed-id" || !strings.Contains(hits[0].Snippet, "AlphaToken") {
		t.Fatalf("ASCII FTS search failed: %#v %v", hits, err)
	}
	// Live transcript ahead of FTS step_count (both user CJK and assistant reply)
	hits, err = driver.SearchHistory(t.Context(), "实时历史关键字", 10, nil)
	if err != nil || len(hits) != 1 || hits[0].NativeID != liveID || strings.Contains(hits[0].Snippet, "USER_REQUEST") {
		t.Fatalf("live user transcript search failed: %#v %v", hits, err)
	}
	hits, err = driver.SearchHistory(t.Context(), "livereplytoken", 10, nil)
	if err != nil || len(hits) != 1 || hits[0].NativeID != liveID {
		t.Fatalf("live assistant transcript search failed: %#v %v", hits, err)
	}
	// Thinking, metadata wrappers, and tool output must not match
	for _, hidden := range []string{"secret_thinking_only", "ignored_meta", "ignored_tool_output"} {
		hits, err = driver.SearchHistory(t.Context(), hidden, 10, nil)
		if err != nil || len(hits) != 0 {
			t.Fatalf("expected no match for %q, got %#v %v", hidden, hits, err)
		}
	}
}

func TestAGYActiveArchiveWatch(t *testing.T) {
	home := t.TempDir()
	t.Setenv("USERPROFILE", home)
	root := filepath.Join(home, ".gemini", "antigravity-cli")
	if err := os.MkdirAll(root, 0700); err != nil {
		t.Fatal(err)
	}
	cwd := t.TempDir()
	uri := url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(cwd), "/")}
	raw, _ := json.Marshal([]string{uri.String()})
	dbPath := filepath.Join(root, "conversation_summaries.db")
	run := fixtureDB(t, dbPath)
	run(`CREATE TABLE conversation_summaries(conversation_id,workspace_uris,title,preview,last_modified_time,step_count,parent_conversation_id,nesting_depth,app_data_dir)`)
	run(`INSERT INTO conversation_summaries VALUES ('init-1', ?1, 'Initial', 'hello', '2026-12-25 01:00:00+00:00', 1, '', 0, 'antigravity-cli')`, string(raw))

	driver := &Driver{Kind: "agy", Env: []string{"HOME=" + home}}
	var _ protocol.ActiveArchive = driver
	changes := driver.ArchiveChanges()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go driver.watchAGYArchive(ctx, 25*time.Millisecond)
	time.Sleep(80 * time.Millisecond)

	// Baseline session should not emit on startup.
	select {
	case id := <-changes:
		t.Fatalf("unexpected initial notification: %s", id)
	default:
	}

	// Update DB with a new root conversation and verify push + ArchiveSession.
	run(`INSERT INTO conversation_summaries VALUES ('new-1', ?1, 'Fresh title', 'world', '2026-12-25 02:00:00+00:00', 2, '', 0, 'antigravity-cli')`, string(raw))
	// Ensure mtime moves forward even on coarse filesystems.
	future := time.Now().Add(2 * time.Second)
	_ = os.Chtimes(dbPath, future, future)

	select {
	case id := <-changes:
		if id != "new-1" {
			t.Fatalf("expected new-1, got %s", id)
		}
		src, err := driver.ArchiveSession(t.Context(), id)
		if err != nil || src.NativeID != "new-1" || src.Title != "Fresh title" {
			t.Fatalf("ArchiveSession failed: %#v %v", src, err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for agy archive change push")
	}
}

func TestACPSessionOwnership(t *testing.T) {
	for _, tc := range []struct {
		kind, id, message string
		occupied          bool
	}{
		{"agy", "one", "conversation one: leased by another host", true},
		{"agy", "one", "conversation lease lost to another host", true},
		{"agy", "two", "conversation one: leased by another host", false},
		{"agy", "one", "Conversation already open", false},
		{"dsh", "one", `session "one" is already owned by an active write handle`, true},
		{"dsh", "two", `session "one" is already owned by an active write handle`, false},
		{"dsh", "", `session "" is already owned by an active write handle`, false},
	} {
		p := &peer{driver: &Driver{Kind: tc.kind}, id: tc.id}
		err := p.acpSessionError(&stdio.Rejection{Code: -32603, Message: tc.message})
		if errors.Is(err, protocol.ErrSessionInUse) != tc.occupied {
			t.Errorf("%+v: %v", tc, err)
		}
		if errors.Is(p.acpSessionError(errors.New(tc.message)), protocol.ErrSessionInUse) {
			t.Errorf("transport failure classified as ownership: %+v", tc)
		}
	}
}

func TestAGYAuthErrors(t *testing.T) {
	cases := []error{
		&stdio.Rejection{Code: -32000, Message: "Authentication required"},
		errors.New("exit status 1: Error: Please sign in to view available models. Launch the CLI without arguments to sign in."),
		errors.New("exit status 1: Error: not signed in; run 'agy login' to sign in"),
	}
	for _, err := range cases {
		got := agyError(err)
		if !strings.Contains(got.Error(), "agy login") || !errors.Is(got, err) {
			t.Fatalf("unexpected agyError(%v) = %v", err, got)
		}
		var rpcErr *protocol.RPCError
		if !errors.As(got, &rpcErr) || rpcErr.Code != -32000 {
			t.Fatalf("agyError(%v) should unwrap to *protocol.RPCError{-32000} to avoid HTTP 502, got %v", err, rpcErr)
		}
	}
	other := errors.New("network timeout")
	if agyError(other) != other {
		t.Fatalf("non-auth error should pass through unchanged: %v", agyError(other))
	}
}

func TestCodexRolloutWindowsPathAndDSHPwshShell(t *testing.T) {
	// Reject traversal and empty paths even with Windows verbatim prefix.
	for _, bad := range []string{"", "relative/rollout.jsonl", `\\?\C:\a\..\b\rollout.jsonl`, "/tmp/a/../b"} {
		if _, ok := cleanCodexRolloutPath(bad); ok {
			t.Errorf("cleanCodexRolloutPath(%q) unexpectedly accepted", bad)
		}
	}
	// Verify Windows verbatim strip + clean check works on absolute host paths.
	dir := t.TempDir()
	rollout := filepath.Join(dir, "sessions", "rollout-2026-12-29T00-00-00-t1.jsonl")
	if got, ok := cleanCodexRolloutPath(rollout); !ok || got != rollout {
		t.Fatalf("cleanCodexRolloutPath(%q) = %q, %v", rollout, got, ok)
	}
	// DSH Windows pwsh direct shell command detection and exit-code extraction.
	ev := dshEvent{
		Type: "command/run",
		Data: object{
			"commandId": "capri-shell-1",
			"name":      "pwsh",
			"args":      "echo hi",
			"source":    object{"kind": "user"},
		},
	}
	if got := ev.shellCommand(); got != "echo hi" {
		t.Fatalf("dshEvent.shellCommand() for pwsh = %q, want %q", got, "echo hi")
	}
	tool := &protocol.Tool{
		Title:  "pwsh",
		Status: "completed",
		Extra:  object{"content": []any{object{"content": object{"text": "failed\n[exit code: 7]"}}}},
	}
	out := object{}
	setDSHToolOutput(tool, out)
	if tool.Status != "failed" || out["exitCode"] != 7 {
		t.Fatalf("setDSHToolOutput(pwsh) = status %q out %v, want failed / exitCode 7", tool.Status, out)
	}
}
