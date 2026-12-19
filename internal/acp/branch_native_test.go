package acp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Only the model is simulated. Grok writes the test file, captures snapshots,
// forks sessions, creates the worktree and performs each restore itself.
func TestGrokNativeBranches(t *testing.T) {
	t.Setenv("ACP_INIT_CLIENT_IDENTIFIER", "")
	bin := os.Getenv("CAPRI_TEST_GROK_BIN")
	if bin == "" {
		t.Skip("set CAPRI_TEST_GROK_BIN to run the isolated native test")
	}
	if !filepath.IsAbs(bin) {
		t.Fatal("expected an absolute binary path")
	}
	for _, tc := range []struct {
		mode  string
		index int
	}{
		{capri.FilesOnly, 1}, {capri.ConversationAndFiles, 1}, {capri.ConversationOnly, 1},
		{capri.ConversationAndFiles, 0}, {capri.ConversationAndFiles, 2},
	} {
		t.Run(fmt.Sprintf("%s-%d", tc.mode, tc.index), func(t *testing.T) { testGrokNativeBranch(t, tc.mode, tc.index) })
	}
}

func nativeGrokConfig(t *testing.T, dir, modelURL string) GrokConfig {
	t.Helper()
	home := filepath.Join(dir, ".grok")
	write := func(path, text string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(home, "config.toml"), `[models]
default="offline"
[model.offline]
model="offline"
base_url="`+modelURL+`/v1"
api_backend="chat_completions"
api_key="fixture"
context_window=64000
max_retries=0
`)
	exe := filepath.Join(dir, "grok-offline")
	write(exe, `#!/bin/sh
cd "$TEST_DIR/repo" || exit 1
exec /usr/bin/env -i PATH=/usr/bin:/bin HOME="$TEST_DIR" GROK_HOME="$TEST_DIR/.grok" XDG_CONFIG_HOME="$TEST_DIR" XDG_DATA_HOME="$TEST_DIR" XDG_CACHE_HOME="$TEST_DIR" XAI_API_KEY=fixture GROK_ACTIVE_AGENT_MESSAGES="$GROK_ACTIVE_AGENT_MESSAGES" DO_NOT_TRACK=1 HTTP_PROXY=http://127.0.0.1:1 HTTPS_PROXY=http://127.0.0.1:1 NO_PROXY=127.0.0.1 "$CAPRI_TEST_GROK_BIN" "$@"
`)
	if err := os.Chmod(exe, 0700); err != nil {
		t.Fatal(err)
	}
	return GrokConfig{Bin: exe, WebClient: true, GrokHome: home, LastSessionFile: filepath.Join(dir, "last.json"), SpawnEnv: []string{"TEST_DIR=" + dir}}
}

func testGrokNativeBranch(t *testing.T, mode string, index int) {
	dir := t.TempDir()
	home, cwd := filepath.Join(dir, ".grok"), filepath.Join(dir, "repo")
	for _, path := range []string{home, cwd} {
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	var turn atomic.Int32
	var compacting atomic.Bool
	file := filepath.Join(cwd, "file")
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		origin, rest, _ := strings.Cut(r.UserAgent(), " ")
		version, ok := strings.CutPrefix(origin, "grok-web/")
		if !ok || version == "" || !strings.HasPrefix(rest, "grok-shell/"+version+" ") {
			t.Errorf("unexpected Grok User-Agent %q", r.UserAgent())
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
		if !compacting.Load() && len(req.Tools) > 0 && len(req.Messages) > 0 && req.Messages[len(req.Messages)-1].Role == "user" {
			args, _ := json.Marshal(map[string]string{"file_path": file, "content": fmt.Sprint(turn.Load())})
			fmt.Fprintf(w, `data: {"id":"fixture","object":"chat.completion.chunk","created":1700000000,"model":"offline","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"file_%d","type":"function","function":{"name":"write","arguments":%q}}]},"finish_reason":null}]}`+"\n\n", turn.Load(), args)
			fmt.Fprint(w, `data: {"id":"fixture","object":"chat.completion.chunk","created":1700000000,"model":"offline","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`+"\n\ndata: [DONE]\n\n")
			return
		}
		text := fmt.Sprintf("reply %d", turn.Load())
		if compacting.Load() {
			text = "later-summary " + strings.Repeat("A local summary of the first two replies in a temporary repository. ", 18)
		}
		fmt.Fprintf(w, "data: {\"id\":\"fixture\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,\"model\":\"offline\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"%s\"},\"finish_reason\":null}]}\n\n", text)
		fmt.Fprint(w, `data: {"id":"fixture","object":"chat.completion.chunk","created":1700000000,"model":"offline","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
	}))
	defer model.Close()
	write := func(path, text string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	read := func(path string) []byte {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	cfg := nativeGrokConfig(t, dir, model.URL)
	write(file, "0")
	for _, args := range [][]string{{"init", "-q"}, {"add", "file"}, {"-c", "user.name=offline", "-c", "user.email=test@example.org", "commit", "-qm", "base"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = cwd
		cmd.Env = []string{"HOME=" + dir, "PATH=/usr/bin:/bin", "GIT_CONFIG_NOSYSTEM=1"}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatal(err, string(out))
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	b := NewBridge(cfg)
	defer func() { b.Shutdown() }()
	id, err := b.CreateSession(ctx, SessionConfig{Cwd: cwd})
	if err != nil {
		t.Fatal(err)
	}
	source := protocol.HistorySource{ID: id, NativeID: id, Cwd: cwd}
	events, unsubscribe := b.Subscribe()
	defer unsubscribe()
	prompts := []string{"same", "same", "last"}
	for i, q := range prompts {
		if i == 2 {
			compacting.Store(true)
			if _, err := b.CompactSession(ctx, id, "offline summary"); err != nil {
				t.Fatal(err)
			}
			compacting.Store(false)
		}
		turn.Store(int32(i + 1))
		approved := false
		done := make(chan error, 1)
		go func(bridge *Bridge) {
			stop, _, err := bridge.PromptWithOpts(ctx, id, []ContentBlock{{"type": "text", "text": q}}, PromptOpts{})
			if err == nil && stop != "end_turn" {
				err = fmt.Errorf("unexpected stop: %v", stop)
			}
			done <- err
		}(b)
	turnLoop:
		for {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
				break turnLoop
			case event := <-events:
				if event["type"] != "client_request" {
					continue
				}
				params := event["params"].(map[string]any)
				tool := params["toolCall"].(map[string]any)
				input := tool["rawInput"].(map[string]any)
				if approved || params["sessionId"] != id || input["variant"] != "Write" || input["file_path"] != file || input["content"] != fmt.Sprint(i+1) {
					t.Fatal("unexpected permission scope", input)
				}
				// Grok can also tag enable-always-approve as allow_once.
				const once = "allow-once"
				matches := 0
				for _, raw := range params["options"].([]any) {
					opt := raw.(map[string]any)
					if opt["optionId"] == once && opt["kind"] == "allow_once" {
						matches++
					}
				}
				if matches != 1 {
					t.Fatal("expected exactly one one-time grant")
				}
				approved = true
				if err := b.RespondInteraction(capri.ClientResponse{
					RequestID: event["requestId"].(string), SessionID: event["sessionId"].(string),
					InteractionKind: event["interactionKind"].(string), ReceivedAt: event["receivedAt"].(int64),
					Result: map[string]any{"outcome": "accepted", "optionId": once},
				}); err != nil {
					t.Fatal(err)
				}
			}
		}
		if !approved {
			t.Fatalf("turn %d wrote without a one-time grant", i+1)
		}
		if got := string(read(file)); got != fmt.Sprint(i+1) {
			t.Fatal("unexpected file", got)
		}
	}
	messages := func(sid, dir string) []string {
		t.Helper()
		page, err := b.localUpdatesPage(sid, dir, SessionUpdatesOpts{})
		if err != nil {
			t.Fatal(err)
		}
		var texts []string
		for _, raw := range page.Updates {
			update := raw.(map[string]any)["params"].(map[string]any)["update"].(map[string]any)
			if update["sessionUpdate"] == "user_message_chunk" || update["sessionUpdate"] == "agent_message_chunk" {
				texts = append(texts, contentText(update["content"]))
			}
		}
		return texts
	}
	all := []string{"same", "reply 1", "same", "reply 2", "last", "reply 3"}
	waitFor := func(sid string, want []string) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for {
			got := messages(sid, cwd)
			if slices.Equal(got, want) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s got %v want %v", sid, got, want)
			}
			time.Sleep(30 * time.Millisecond)
		}
	}
	waitFor(id, all)
	original := sessionUpdatesFile(home, cwd, id)
	before := read(original)
	chatFile := filepath.Join(filepath.Dir(original), "chat_history.jsonl")
	pointsFile := filepath.Join(filepath.Dir(original), "rewind_points.jsonl")
	chatBefore, pointsBefore := read(chatFile), read(pointsFile)
	list, err := b.Branch(ctx, source, "list", "")
	if err != nil {
		t.Fatal(err)
	}
	rows := list.Data.Messages
	if len(rows) != 3 {
		t.Fatal(rows)
	}
	tail, err := b.localUpdatesPage(id, cwd, SessionUpdatesOpts{TurnIndex: new(1)})
	if err != nil || tail.Updates[0].(map[string]any)["branchEntryId"] != rows[2].EntryID {
		t.Fatal(tail, err)
	}
	ids := []string{id}
	for i := 0; i < 4; i++ {
		action, entry := "clone", ""
		if i < 3 {
			action = "fork"
			entry = rows[i].EntryID
		}
		child, err := b.Branch(ctx, source, action, entry)
		if err != nil || child.Data.Warning != "" || child.Session == nil {
			t.Fatal(i, child, err)
		}
		ids = append(ids, child.Session.ID)
		waitFor(child.Session.ID, all[:min(i+1, 3)*2])
		if i == 0 {
			chat := read(filepath.Join(filepath.Dir(sessionUpdatesFile(home, cwd, child.Session.ID)), "chat_history.jsonl"))
			if bytes.Contains(chat, []byte("later-summary")) || !bytes.Contains(chat, []byte("reply 1")) {
				t.Fatal("compacted child inherited a later summary or lost the first reply")
			}
		}
		if !bytes.Equal(before, read(original)) || !bytes.Equal(chatBefore, read(chatFile)) || !bytes.Equal(pointsBefore, read(pointsFile)) || string(read(file)) != "3" || b.ActiveSessionID() != id {
			t.Fatal("source history or focus changed")
		}
	}
	b.Shutdown()
	b = NewBridge(cfg)
	for i, sid := range ids {
		if _, err := b.ResumeSession(ctx, sid, cwd); err != nil {
			t.Fatal(err)
		}
		count := i
		if i == 0 || i == 4 {
			count = 3
		}
		waitFor(sid, all[:count*2])
	}
	if mode == capri.ConversationAndFiles {
		write(file, "external")
	}
	sid := id
	req := capri.RewindRequest{Target: capri.Target{SessionID: sid, Cwd: cwd}, Action: "list"}
	result, err := b.Rewind(ctx, req)
	if err != nil || len(result.Points) != 3 {
		t.Fatal(result, err)
	}
	req.EntryID, req.Mode = result.Points[index].EntryID, mode
	if mode != capri.ConversationOnly {
		req.Action = "preview"
		preview, err := b.Rewind(ctx, req)
		if err != nil || preview.PreviewID == "" {
			t.Fatal(preview, err)
		}
		if mode == capri.ConversationAndFiles && (len(preview.Conflicts) != 1 || string(read(file)) != "external") {
			t.Fatal(preview)
		}
		req.PreviewID, req.ConfirmConflicts = preview.PreviewID, len(preview.Conflicts) > 0
	}
	req.Action, req.Confirmed = "execute", true
	applied, err := b.Rewind(ctx, req)
	wantFile := fmt.Sprint(index)
	if mode == capri.ConversationOnly {
		wantFile = "3"
	}
	if err != nil || applied.Warning != "" || string(read(file)) != wantFile {
		t.Fatal(applied, err)
	}
	if mode == capri.FilesOnly {
		waitFor(sid, all)
	} else {
		if applied.PromptText != prompts[index] {
			t.Fatal(applied)
		}
		waitFor(sid, all[:2*index])
	}
	waitFor(ids[4], all)
	if mode != capri.FilesOnly {
		return
	}
	wt, err := b.ResumeWorktree(ctx, capri.WorktreeResumeRequest{SessionID: ids[3], SourceCwd: cwd, CopyMode: "dirty"})
	if err != nil || wt["warning"] != nil || wt["parentSessionId"] != ids[3] {
		t.Fatal(wt, err)
	}
	targetDir, targetID := wt["effectiveCwd"].(string), wt["sessionId"].(string)
	if got := read(filepath.Join(targetDir, "file")); string(got) != "1" {
		t.Fatal(string(got))
	}
	b.Shutdown()
	b = NewBridge(cfg)
	for _, target := range []struct{ id, dir string }{{ids[3], cwd}, {targetID, targetDir}} {
		if _, err := b.ResumeSession(ctx, target.id, target.dir); err != nil {
			t.Fatal(err)
		}
		if got := messages(target.id, target.dir); !slices.Equal(got, all) {
			t.Fatalf("resumed %s: got %v want %v", target.id, got, all)
		}
	}
}
