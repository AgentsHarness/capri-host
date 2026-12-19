package rpc_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/rpc"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Seed the provider without a Manager, public index, or Host transcript.
// Reopen with a separate connection and verify the original model context.
func TestNativeExternalHistory(t *testing.T) {
	for _, kind := range []string{"codex", "dsh"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			var seen atomic.Bool
			external := controlDriver(t, kind, func(w http.ResponseWriter, req *http.Request) {
				body, _ := io.ReadAll(req.Body)
				contents := string(body)
				n := int32(1)
				if strings.Contains(contents, "continue-imported") {
					n = 2
					seen.Store(strings.Contains(contents, "external-first") && strings.Contains(contents, "native-answer-1"))
				}
				if kind == "codex" {
					controlResponse(w, n, fmt.Sprintf("native-answer-%d", n))
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprintf(w, `data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"native-answer-%d"}}]}`+"\n\n", n)
				fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":12,"completion_tokens":4,"total_tokens":16}}`+"\n\ndata: [DONE]\n\n")
			})
			dir := t.TempDir()
			cwd, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			terminal := make(chan protocol.Event, 1)
			options := protocol.OpenOptions{ID: "external", Cwd: cwd}
			if kind == "codex" {
				options.Permission = "auto"
			}
			p, opened, err := external.Open(ctx, options, protocol.Sink{Emit: func(e protocol.Event) {
				if e.Type == protocol.Done || e.Type == protocol.Failed || e.Type == protocol.Cancelled {
					terminal <- e
				}
			}})
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			blocks := func(text string) []capri.ContentBlock { return []capri.ContentBlock{{"type": "text", "text": text}} }
			if err := p.Start(ctx, protocol.Prompt{ID: "external-turn", Blocks: blocks("external-first")}); err != nil {
				t.Fatal(err)
			}
			select {
			case event := <-terminal:
				if event.Type != protocol.Done {
					t.Fatal(event)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			p.Close()
			newHost := func() *runtime.Manager {
				d := &rpc.Driver{Kind: kind, Bin: external.Bin, Env: external.Env}
				return runtime.New(runtime.Config{Dir: dir, Preferred: kind}, d)
			}
			host := newHost()
			defer func() { host.Shutdown() }()
			id := external.ArchiveID(opened.NativeID)
			rows, _, _, err := host.ListSessions(ctx)
			if err != nil || len(rows) != 1 {
				t.Fatalf("list %v: %v", rows, err)
			}
			row := rows[0].(map[string]any)
			if row["sessionId"] != id || row["cwd"] != cwd || row["runtimeId"] != kind || row["title"] == "" {
				t.Fatalf("wanted %s in %s, got %v", id, cwd, row)
			}
			recent, err := host.WorkspaceSummaries(ctx, new(10))
			if err != nil || len(recent.([]any)) != 1 {
				t.Fatal(recent, err)
			}
			host.Shutdown()
			host = newHost()
			if _, err = host.LoadSession(ctx, id, cwd); err != nil {
				t.Fatal("direct restore", err)
			}
			check := func(turns int) {
				t.Helper()
				page, err := host.SessionUpdates(ctx, id, cwd)
				raw, _ := json.Marshal(page.Updates)
				if err != nil || len(page.PromptStarts) != turns || page.PromptPreviews[0] != "external-first" || strings.Count(string(raw), "native-answer-1") != 1 || !strings.Contains(string(raw), "branchEntryId") {
					t.Fatalf("history %d: %v %s", turns, err, raw)
				}
				if kind == "codex" && !strings.Contains(string(raw), `"permission":"auto"`) {
					t.Fatalf("missing native approval reviewer in replay: %s", raw)
				}
			}
			check(1)
			if len(host.Snapshot().Roster) != 0 {
				t.Fatal("reading history attached a peer")
			}
			if entries, _ := os.ReadDir(filepath.Join(dir, "sessions")); len(entries) != 0 {
				t.Fatal("browsing copied native data to the Host")
			}
			events, unsubscribe := host.Subscribe()
			defer unsubscribe()
			if _, _, err := host.PromptWithOpts(ctx, id, blocks("continue-imported"), capri.PromptOpts{}); err != nil {
				t.Fatal(err)
			}
			for !seen.Load() || host.SessionStateOf(id).Busy {
				select {
				case e := <-events:
					if e["type"] == "error" {
						t.Fatal(e)
					}
					if e["type"] == "done" && !seen.Load() {
						t.Fatal("lost native prefix")
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			check(2)
			query := capri.NativeSearchRequest{RuntimeID: kind, Query: "native-answer"}
			hits, err := host.StreamHistory(ctx, query, func(part []capri.NativeSessionHit) {
				for _, hit := range part {
					if hit.SessionID != id || hit.Cwd != cwd || hit.RuntimeID != kind {
						t.Fatal("foreign search preview", hit)
					}
				}
			})
			if err != nil || len(hits) != 1 || hits[0].SessionID != id || !strings.Contains(hits[0].Snippet, "native-answer") {
				t.Fatal("native full-text search", hits, err)
			}
			change := capri.ArchiveChange{Target: capri.Target{SessionID: id, Cwd: cwd}, RuntimeID: kind, Action: capri.ArchiveSession}
			if _, err = host.ChangeArchive(ctx, change); err != nil {
				t.Fatal("archive", err)
			}
			if rows, _, _, err := host.ListSessions(ctx); err != nil || len(rows) != 0 {
				t.Fatal("archived row still visible", rows, err)
			}
			archived, err := host.ArchivedSessions(ctx, kind)
			if err != nil || len(archived) != 1 || archived[0].SessionID != id {
				t.Fatal("archive box", archived, err)
			}
			change.Action = capri.RestoreSession
			if _, err = host.ChangeArchive(ctx, change); err != nil {
				t.Fatal("restore", err)
			}
			check(2)
			if _, err = host.SessionDelete(ctx, id); err != nil {
				t.Fatal(err)
			}
			host.Shutdown()
			host = newHost()
			if rows, _, _, err := host.ListSessions(ctx); err != nil || len(rows) != 0 {
				t.Fatal("hidden row came back", rows, err)
			}
			hits, err = host.StreamHistory(ctx, query, func(part []capri.NativeSessionHit) {
				t.Error("hidden row in search preview", part)
			})
			if err != nil || len(hits) != 0 {
				t.Fatal("hidden row in search", hits, err)
			}
			if entries, err := external.ArchiveSessions(ctx); err != nil || len(entries) != 1 {
				t.Fatal("provider history was deleted", entries, err)
			}
			external.CloseArchive()
		})
	}
}
