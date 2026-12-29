package rpc_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/rpc"
	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Only the model is simulated. Native fork, storage, resume and the history
// visible in the next model request all run through the installed CLIs.
func TestNativeRPCBranches(t *testing.T) {
	for _, kind := range []string{"dsh", "codex"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			var calls atomic.Int32
			driver := controlDriver(t, kind, func(w http.ResponseWriter, r *http.Request) {
				data, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					return
				}
				n := calls.Add(1)
				body := string(data)
				if strings.Contains(body, "continue-child") {
					if !strings.Contains(body, "parent-one") || !strings.Contains(body, "answer-1") || strings.Contains(body, "parent-two") {
						t.Error("forked model received the wrong prefix")
					}
					var request struct{ Model string }
					if json.Unmarshal(data, &request) != nil || kind == "dsh" && request.Model != "beta" || kind == "codex" && request.Model != "gpt-5.5" {
						t.Error("child used wrong model", request.Model)
					}
				}
				if kind == "codex" {
					controlResponse(w, n, fmt.Sprintf("answer-%d", n))
				} else {
					w.Header().Set("Content-Type", "text/event-stream")
					fmt.Fprintf(w, `data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"answer-%d"}}]}`+"\n\n", n)
					fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
				}
			})
			cfg := runtime.Config{Dir: t.TempDir(), Preferred: kind}
			host := runtime.New(cfg, driver)
			defer func() { host.Shutdown() }()
			restart := func() {
				host.Shutdown()
				driver = &rpc.Driver{Kind: kind, Bin: driver.Bin, Env: driver.Env}
				host = runtime.New(cfg, driver)
			}
			cwd, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			parent, err := host.CreateSession(ctx, capri.SessionConfig{RuntimeID: kind, Cwd: cwd})
			if err != nil {
				t.Fatal(err)
			}
			prompt := func(id, text string) {
				t.Helper()
				events, unsubscribe := host.Subscribe()
				defer unsubscribe()
				if _, _, err := host.PromptWithOpts(ctx, id, []capri.ContentBlock{{"type": "text", "text": text}}, capri.PromptOpts{}); err != nil {
					t.Fatal(err)
				}
				for {
					select {
					case event := <-events:
						if event["type"] == "error" {
							t.Fatal(event)
						}
						if event["type"] == "done" && event["sessionId"] == id {
							return
						}
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
				}
			}
			prompt(parent, "parent-one")
			prompt(parent, "parent-two")
			name, err := host.RenameSession(ctx, parent, "  Branch\r\nsource ")
			if err != nil || name["title"] != "Branch source" {
				t.Fatal("rename", name, err)
			}
			model := "gpt-5.5"
			if kind == "dsh" {
				model = `["fixture","beta"]`
			}
			if warning, err := host.SetModel(ctx, parent, model, "high", 0); err != nil || warning != "" {
				t.Fatal(warning, err)
			}
			if _, err := host.RuntimeModes(ctx, capri.RuntimeModesRequest{RuntimeID: kind, SessionID: parent}, &capri.ModePatch{Permission: "read-only", Plan: new(true)}); err != nil {
				t.Fatal(err)
			}
			branch := func(id, action, entry string) capri.BranchResult {
				t.Helper()
				out, err := host.Branch(ctx, capri.BranchRequest{RuntimeID: kind, Target: capri.Target{SessionID: id, Cwd: cwd}, Action: action, EntryID: entry})
				if err != nil {
					t.Fatalf("%s %s: %v", action, id, err)
				}
				return out
			}
			list := branch(parent, "list", "").Messages
			if len(list) != 2 || list[0].Text != "parent-one" || list[1].Text != "parent-two" || list[0].EntryID == list[1].EntryID {
				t.Fatal("invalid branch points", list)
			}
			fork := branch(parent, "fork", list[0].EntryID)
			clone := branch(parent, "clone", "")
			if fork.IncludesTurn == nil || !*fork.IncludesTurn || fork.SessionID == clone.SessionID || fork.Warning != "" || clone.Warning != "" {
				t.Fatal("invalid branch result", fork, clone)
			}
			if _, err := host.Branch(ctx, capri.BranchRequest{RuntimeID: kind, Target: capri.Target{SessionID: clone.SessionID, Cwd: cwd}, Action: "fork", EntryID: list[0].EntryID}); !errors.Is(err, protocol.ErrInvalid) {
				t.Fatal("accepted another thread's locator", err)
			}
			t.Run("occupied", func(t *testing.T) {
				reader := runtime.New(runtime.Config{Dir: t.TempDir(), Preferred: kind}, &rpc.Driver{Kind: kind, Bin: driver.Bin, Env: driver.Env})
				defer reader.Shutdown()
				details, err := host.SessionDetails(ctx, parent)
				if err != nil {
					t.Fatal(err)
				}
				sourceID := driver.ArchiveID(details.(capri.Details).ConversationID)
				if _, err := reader.ResumeSession(ctx, sourceID, cwd); err != nil {
					t.Fatal(err)
				}
				if _, err := reader.ResumeSession(ctx, sourceID, cwd, map[string]any{"capriRetryWriter": true}); !errors.Is(err, protocol.ErrSessionInUse) {
					t.Fatal("retry missed writer conflict", err)
				}
				req := capri.BranchRequest{RuntimeID: kind, Target: capri.Target{SessionID: sourceID, Cwd: cwd}, Action: "list"}
				if _, err := reader.Branch(ctx, req); !errors.Is(err, protocol.ErrSessionInUse) {
					t.Fatal("expected a writer conflict", err)
				}
				req.Action = "clone"
				child, err := reader.Branch(ctx, req)
				if err != nil || child.SessionID == sourceID || child.SessionID == "" {
					t.Fatal("clone occupied session", child, err)
				}
				req.Action, req.SessionID = "list", child.SessionID
				history, err := reader.Branch(ctx, req)
				if err != nil || len(history.Messages) != 2 || history.Messages[1].Text != "parent-two" {
					t.Fatal("open cloned history", history, err)
				}
				req.SessionID = sourceID
				if _, err := reader.Branch(ctx, req); !errors.Is(err, protocol.ErrSessionInUse) {
					t.Fatal("source ownership changed", err)
				}
			})
			restart()
			details, err := host.SessionDetails(ctx, parent)
			if err != nil {
				t.Fatal(err)
			}
			rows, err := driver.ArchiveSessions(ctx)
			if err != nil || !slices.ContainsFunc(rows, func(row protocol.DiscoveredSession) bool {
				return row.NativeID == details.(capri.Details).ConversationID && row.Title == "Branch source"
			}) {
				t.Fatal("native rename was not persisted", rows, err)
			}
			check := func(id string, count int) {
				t.Helper()
				page, err := host.SessionUpdates(ctx, id, cwd)
				if err != nil || len(page.PromptStarts) != count {
					t.Fatalf("%s: expected %d prompts, got %v: %v", id, count, page.PromptPreviews, err)
				}
				var anchors []string
				for _, raw := range page.Updates {
					row := raw.(map[string]any)
					params := row["params"].(map[string]any)
					if params["sessionId"] != id {
						t.Fatal("replayed another session's envelope")
					}
					if anchor, ok := row["branchEntryId"].(string); ok {
						if params["update"].(map[string]any)["sessionUpdate"] != "agent_message_chunk" {
							t.Fatal("branch anchor outside the assistant response")
						}
						anchors = append(anchors, anchor)
					}
				}
				if id != parent || count < 2 {
					messages := branch(id, "list", "").Messages
					if len(anchors) != count || len(messages) != count {
						t.Fatal("missing native branch anchors", id, anchors, messages)
					}
					for i, anchor := range anchors {
						if anchor != messages[i].EntryID {
							t.Fatal("replayed anchor differs from native picker", id, anchor, messages[i])
						}
					}
				}
				text, _ := json.Marshal(page.Updates)
				if strings.Contains(string(text), "answer-1") != (count > 0) || strings.Contains(string(text), "parent-two") != (count == 2 && id != fork.SessionID) {
					t.Fatal("replayed the wrong history", id, count, page.PromptPreviews)
				}
			}
			check(parent, 2)
			check(fork.SessionID, 1)
			check(clone.SessionID, 2)
			for _, child := range []string{fork.SessionID, clone.SessionID} {
				modes, err := host.RuntimeModes(ctx, capri.RuntimeModesRequest{RuntimeID: kind, SessionID: child}, nil)
				if err != nil || modes.Permission != "read-only" || modes.Plan == nil || !*modes.Plan {
					t.Fatal("lost current controls", child, modes, err)
				}
				models, err := host.RuntimeModels(ctx, kind, child)
				if err != nil || models.CurrentModelID != model || models.ReasoningEffort != "high" {
					t.Fatal("lost model selection", child, models.CurrentModelID, models.ReasoningEffort, err)
				}
			}
			prompt(fork.SessionID, "continue-child")
			check(fork.SessionID, 2)
			check(parent, 2)
			check(clone.SessionID, 2)
			if kind == "codex" {
				req := capri.RewindRequest{RuntimeID: kind, Target: capri.Target{SessionID: parent, Cwd: cwd}, Action: "list"}
				points, err := host.Rewind(ctx, req)
				if err != nil || len(points.Points) != 2 {
					t.Fatal("missing rewind points", points, err)
				}
				req.Action, req.Mode, req.EntryID = "execute", capri.ConversationOnly, points.Points[1].EntryID
				if _, err := host.Rewind(ctx, req); !errors.Is(err, protocol.ErrInvalid) {
					t.Fatal("accepted an unconfirmed revert", err)
				}
				req.Confirmed = true
				prompt(parent, "parent-three")
				if _, err := host.Rewind(ctx, req); !errors.Is(err, protocol.ErrConflict) {
					t.Fatal("reverted a turn appended after confirmation", err)
				}
				listing := capri.RewindRequest{RuntimeID: kind, Target: req.Target, Action: "list"}
				points, err = host.Rewind(ctx, listing)
				if err != nil || len(points.Points) != 3 {
					t.Fatal("lost an appended prompt", points, err)
				}
				req.EntryID = points.Points[1].EntryID
				result, err := host.Rewind(ctx, req)
				if err != nil || result.TargetPromptIndex == nil || *result.TargetPromptIndex != 1 || result.PromptText != "parent-two" {
					t.Fatal("failed to revert", result, err)
				}
				check(parent, 1)
				check(clone.SessionID, 2)
				if _, err := host.Rewind(ctx, req); !errors.Is(err, protocol.ErrConflict) {
					t.Fatal("accepted a stale revert", err)
				}
				restart()
				check(parent, 1)
				points, err = host.Rewind(ctx, listing)
				if err != nil || len(points.Points) != 1 {
					t.Fatal("missing first point after restart", points, err)
				}
				req.EntryID = points.Points[0].EntryID
				result, err = host.Rewind(ctx, req)
				if err != nil || result.TargetPromptIndex == nil || *result.TargetPromptIndex != 0 || result.PromptText != "parent-one" {
					t.Fatal("failed to revert the first turn", result, err)
				}
				check(parent, 0)
				check(clone.SessionID, 2)
			}
		})
	}
}
