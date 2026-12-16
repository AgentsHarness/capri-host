package rpc_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

func TestNativeCodexReview(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var count atomic.Int32
	blocked := make(chan struct{})
	driver := controlDriver(t, "codex", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Model     string
			Reasoning struct{ Effort string }
			Input     []struct{ Content []struct{ Text string } }
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Model != "gpt-5.5" || body.Reasoning.Effort != "high" || len(body.Input) == 0 {
			t.Error("unexpected review settings", body.Model, body.Reasoning, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		input := body.Input[len(body.Input)-1].Content
		n := count.Add(1)
		if n == 4 {
			close(blocked)
			select {
			case <-r.Context().Done():
			case <-ctx.Done():
			}
			return
		}
		want := map[int32]string{1: "staged, unstaged, and untracked", 2: "abc1234", 3: "Focus on error handling"}
		if len(input) == 0 || !strings.Contains(input[0].Text, want[n]) || strings.HasPrefix(input[0].Text, "/review") {
			t.Error("wrong native review target", input)
		}
		controlResponse(w, n, fmt.Sprintf(`{"findings":[],"overall_correctness":"patch is correct","overall_explanation":"Reviewed %d","overall_confidence_score":0.9}`, n))
	})
	events := make(chan protocol.Event, 128)
	peer, _, err := driver.Open(ctx, protocol.OpenOptions{ID: "review", Cwd: t.TempDir(), Permission: "read-only"}, protocol.Sink{Emit: func(event protocol.Event) { events <- event }})
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if err := peer.(protocol.Models).SetModel(ctx, "gpt-5.5", "high"); err != nil {
		t.Fatal(err)
	}
	for i, line := range []string{"/review", "/review --commit abc1234", "/review Focus on error handling", "/review cancel", "/review --base non-existent"} {
		if err := peer.Start(ctx, protocol.Prompt{ID: line, Blocks: []capri.ContentBlock{{"type": "text", "text": line}}}); err != nil {
			t.Fatal(line, err)
		}
		want := protocol.Done
		if i == 3 {
			select {
			case <-blocked:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err := peer.Cancel(ctx); err != nil {
				t.Fatal(err)
			}
			want = protocol.Cancelled
		} else if i == 4 {
			want = protocol.Failed
		}
		var text string
	wait:
		for {
			select {
			case event := <-events:
				switch event.Type {
				case protocol.Text:
					text += event.Text
				case protocol.Done, protocol.Cancelled, protocol.Failed:
					if event.Type != want || want == protocol.Done && text != fmt.Sprintf("Reviewed %d", i+1) || want == protocol.Failed && event.Text == "" {
						t.Fatal(line, event.Type, event.Text, text)
					}
					break wait
				}
			case <-ctx.Done():
				t.Fatal(line, ctx.Err())
			}
		}
	}
	if count.Load() != 4 {
		t.Fatal("unexpected requests", count.Load())
	}
}
