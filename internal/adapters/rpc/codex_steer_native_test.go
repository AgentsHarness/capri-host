package rpc_test

import (
	"context"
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

func TestNativeActiveTurnSteer(t *testing.T) {
	const image = "iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAEUlEQVR4nGNgZGJmYWVjgFAAAREAK3j9WJEAAAAASUVORK5CYII="
	for _, kind := range []string{"codex", "dsh"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
			defer cancel()
			started, release := make(chan struct{}), make(chan struct{})
			var count atomic.Int32
			driver := controlDriver(t, kind, func(w http.ResponseWriter, r *http.Request) {
				data, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					return
				}
				n := count.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				if n == 1 {
					close(started)
					select {
					case <-release:
					case <-r.Context().Done():
						return
					case <-ctx.Done():
						return
					}
				} else if n != 2 || !strings.Contains(string(data), "capri-active-steer") || strings.Contains(string(data), "capri-cleared-steer") {
					t.Errorf("request %d missing steer or contains cleared input", n)
				} else if !strings.Contains(string(data), "data:image/") {
					t.Error("missing image in steered request")
				}
				if kind == "codex" {
					controlResponse(w, n, "ok")
				} else {
					fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"ok"}}]}`+"\n\n")
					fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
				}
			})
			host := runtime.New(runtime.Config{Dir: t.TempDir(), Preferred: kind}, driver)
			defer host.Shutdown()
			id, err := host.CreateSession(ctx, capri.SessionConfig{RuntimeID: kind, Cwd: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			events, unsubscribe := host.Subscribe()
			defer unsubscribe()
			prompt := func(text, behavior string) {
				t.Helper()
				opts := capri.PromptOpts{Meta: map[string]any{"promptId": text, "streamingBehavior": behavior}}
				blocks := []capri.ContentBlock{{"type": "text", "text": text}}
				if text == "capri-active-steer" {
					blocks = append(blocks, capri.ContentBlock{"type": "image", "mimeType": "image/png", "data": image})
				}
				if _, _, err := host.PromptWithOpts(ctx, id, blocks, opts); err != nil {
					t.Fatal(err)
				}
			}
			prompt("capri-active-turn", "")
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if kind == "dsh" {
				prompt("capri-cleared-steer", capri.Steer)
				if err := host.ControlQueue(ctx, id, protocol.QueueCommand{Action: "clear"}); err != nil {
					t.Fatal(err)
				}
			}
			prompt("capri-active-steer", capri.Steer)
			close(release)
			var delivered, images int
			for {
				select {
				case event := <-events:
					switch event["type"] {
					case "session_interjection":
						delivered++
						if params := event["params"].(map[string]any); params["interjectionId"] != "capri-active-steer" || params["text"] != "capri-active-steer" {
							t.Fatal(params)
						}
					case "image":
						images++
						if event["data"] != image || event["mimeType"] != "image/png" {
							t.Fatal("incorrect image delivered")
						}
					case "error":
						t.Fatal(event)
					case "done":
						if delivered != 1 || images != 1 || count.Load() != 2 {
							t.Fatal("unexpected delivery or request count", delivered, images, count.Load())
						}
						if kind == "codex" {
							value, err := host.SessionUsage(ctx, id)
							if err != nil {
								t.Fatal(err)
							}
							usage := value.(capri.Usage)
							// Codex discards the blocked response before a model
							// charge. Only the second request completes.
							if usage.ModelCalls != 1 || usage.TotalTokens != 210 || usage.Turns != 1 || usage.UsageIsIncomplete {
								t.Fatal("incorrect charge for steered turn", usage)
							}
						}
						return
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
		})
	}
}
