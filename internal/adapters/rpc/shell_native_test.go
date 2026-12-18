package rpc_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Use the offline fixture so any accidental model submission fails.
func TestNativeDirectShell(t *testing.T) {
	for _, kind := range []string{"dsh", "codex"} {
		t.Run(kind, func(t *testing.T) {
			driver, dir := nativeRPCDriver(t, kind)
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			events := make(chan protocol.Event, 32)
			connection, opened, err := driver.Open(ctx, protocol.OpenOptions{ID: "test-shell", Cwd: dir}, protocol.Sink{
				Emit: func(event protocol.Event) { events <- event },
				Ask: func(request protocol.Interaction, reply func(protocol.Answer) error) {
					if request.Kind != protocol.Permission {
						t.Error("unexpected interaction")
						return
					}
					if err := reply(protocol.Answer{OptionID: "allow-once"}); err != nil {
						t.Error(err)
					}
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer connection.Close()
			source := protocol.HistorySource{ID: "test-shell", Cwd: dir, NativeID: opened.NativeID}
			if tasks, err := driver.ActivityTasks(ctx, source); err != nil || len(tasks.Items) != 0 {
				t.Fatal(tasks, err)
			}
			if agents, err := driver.ActivitySubagents(ctx, source); err != nil || len(agents.Items) != 0 {
				t.Fatal(agents, err)
			}
			const command = "printf 'capri-%s' shell"
			block := capri.ContentBlock{"type": "text", "text": command, "_meta": map[string]any{"bash_command": command}}
			if err := connection.Start(ctx, protocol.Prompt{ID: "shell", Blocks: []capri.ContentBlock{block}}); err != nil {
				t.Fatal(err)
			}
			var output strings.Builder
			for {
				select {
				case <-ctx.Done():
					t.Fatalf("shell did not finish: %s", output.String())
				case e := <-events:
					switch e.Type {
					case protocol.ToolUpdate:
						b, _ := json.Marshal(e.Tool)
						output.Write(b)
					case protocol.Done:
						if !strings.Contains(output.String(), "capri-shell") {
							t.Fatalf("missing command output: %s", output.String())
						}
						rows, err := driver.Replay(ctx, source)
						if err != nil {
							t.Fatal(err)
						}
						raw, err := json.Marshal(rows)
						if err != nil || !strings.Contains(string(raw), `"bash_command"`) || !strings.Contains(string(raw), "capri-shell") {
							t.Fatalf("native replay lost the command or output: %s, %v", raw, err)
						}
						return
					case protocol.Failed, protocol.Cancelled:
						t.Fatalf("turn %s: %s", e.Type, e.Text)
					}
				}
			}
		})
	}
}
