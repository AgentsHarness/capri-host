package rpc_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	"github.com/AgentsHarness/capri-host/internal/runtime"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Real app-server goals can start another turn immediately after turn/completed.
// Keep a second request in flight to check cancellation across that boundary.
func TestNativeCodexGoal(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	var count atomic.Int32
	started := make(chan int32, 8)
	driver := controlDriver(t, "codex", func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		var body struct {
			Model     string
			Reasoning struct{ Effort string }
		}
		n := count.Add(1)
		if err != nil || json.Unmarshal(data, &body) != nil || body.Model != "gpt-5.5" || body.Reasoning.Effort != "high" || !strings.Contains(string(data), "fixture-goal") {
			t.Error("goal lost objective or model settings", n, body.Model, body.Reasoning.Effort, err)
		}
		switch n {
		case 1:
			controlResponse(w, n, "First attempt")
		case 2, 3, 5:
			started <- n
			select {
			case <-r.Context().Done():
			case <-ctx.Done():
			}
		default:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, "{\"error\":{\"message\":\"fixture failed\",\"type\":\"invalid_request_error\"}}")
		}
	})
	host := runtime.New(runtime.Config{Dir: t.TempDir(), Preferred: "codex"}, driver)
	defer host.Shutdown()
	id, err := host.CreateSession(ctx, capri.SessionConfig{RuntimeID: "codex", Cwd: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if warning, err := host.SetModel(ctx, id, "gpt-5.5", "high", 0); err != nil || warning != "" {
		t.Fatal(warning, err)
	}
	if _, err := host.RuntimeModes(ctx, capri.RuntimeModesRequest{RuntimeID: "codex", SessionID: id}, &capri.ModePatch{Permission: "read-only"}); err != nil {
		t.Fatal(err)
	}
	events, unsubscribe := host.Subscribe()
	defer unsubscribe()
	send := func(line string) {
		t.Helper()
		if _, _, err := host.PromptWithOpts(ctx, id, []capri.ContentBlock{{"type": "text", "text": line}}, capri.PromptOpts{}); err != nil {
			t.Fatal(line, err)
		}
	}
	finish := func(reason, want string) {
		t.Helper()
		var text string
		for {
			select {
			case e := <-events:
				if e["sessionId"] != id {
					continue
				}
				switch e["type"] {
				case "chunk":
					text += e["text"].(string)
				case "error":
					if reason != "error" {
						t.Fatal(e)
					}
				case "done":
					if e["stopReason"] != reason || !strings.Contains(text, want) {
						t.Fatal(e, text, want)
					}
					return
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err(), text)
			}
		}
	}
	send("/goal")
	finish("end_turn", "未设置")
	for n, line := range []string{"/goal fixture-goal", "/goal resume"} {
		send(line)
		select {
		case call := <-started:
			if int(call) != n+2 || !host.SessionStateOf(id).Busy {
				t.Fatal("premature goal completion", call)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		host.CancelWithMeta(id, nil)
		finish("cancelled", "fixture-goal")
		send("/goal status")
		finish("end_turn", "已暂停")
		send("/goal pause")
		finish("end_turn", "已暂停")
	}
	send("/goal resume")
	finish("error", "fixture-goal")
	send("/goal status")
	finish("end_turn", "受阻")
	send("/goal clear")
	finish("end_turn", "已清除")
	send("/goal")
	finish("end_turn", "未设置")
	if count.Load() != 4 {
		t.Fatal("unexpected goal continuation", count.Load())
	}
	// Cancel directly after the scheduling acknowledgment, possibly before
	// the first turn/started. No subsequent prompt may adopt that old turn.
	send("/goal fixture-goal-again")
	host.CancelWithMeta(id, nil)
	finish("cancelled", "fixture-goal-again")
	send("/goal status")
	finish("end_turn", "已暂停")
	send("/goal clear")
	finish("end_turn", "已清除")
}

// A pause accepted while the model is still running stops continuations but
// lets that last model response finish and settle the original prompt.
func TestNativeCodexGoalPause(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	ready, finish := make(chan struct{}, 1), make(chan struct{})
	driver := controlDriver(t, "codex", func(w http.ResponseWriter, r *http.Request) {
		ready <- struct{}{}
		select {
		case <-finish:
			controlResponse(w, 1, "last response")
		case <-ctx.Done():
		case <-r.Context().Done():
		}
	})
	events := make(chan protocol.Event, 32)
	peer, _, err := driver.Open(ctx, protocol.OpenOptions{ID: "current", Cwd: t.TempDir()}, protocol.Sink{Emit: func(event protocol.Event) { events <- event }})
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	send := func(line string) {
		t.Helper()
		if err := peer.Start(ctx, protocol.Prompt{ID: line, Blocks: []capri.ContentBlock{{"type": "text", "text": line}}}); err != nil {
			t.Fatal(err)
		}
	}
	send("/goal do work")
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	send("/goal pause")
	close(finish)
	var text string
	for ended := 0; ended < 2; {
		select {
		case event := <-events:
			switch event.Type {
			case protocol.Text:
				text += event.Text
			case protocol.Done:
				ended++
			case protocol.Failed, protocol.Cancelled:
				t.Fatal(event)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err(), text)
		}
	}
	if !strings.Contains(text, "已暂停") || !strings.Contains(text, "last response") || len(ready) > 0 {
		t.Fatal("missing native pause or unexpected continuation", text)
	}
}
