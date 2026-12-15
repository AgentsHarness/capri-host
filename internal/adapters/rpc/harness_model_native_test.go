package rpc_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/protocol"
	capri "github.com/AgentsHarness/capri-hub/wire/session"
)

// Call the peer directly to exercise the native command admission check even
// if the browser and the Host have already checked the previous model.
func TestNativeHarnessCommandImages(t *testing.T) {
	driver, _ := nativeRPCDriver(t, "dsh")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	events := make(chan protocol.Event, 16)
	peer, _, err := driver.Open(ctx, protocol.OpenOptions{ID: "public", Cwd: t.TempDir()}, protocol.Sink{Emit: func(event protocol.Event) { events <- event }})
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if err := peer.(protocol.Models).SetModel(ctx, `["fixture","beta"]`, ""); err != nil {
		t.Fatal(err)
	}
	prompt := func(line string, image bool) (protocol.Kind, string) {
		t.Helper()
		blocks := []capri.ContentBlock{{"type": "text", "text": line}}
		if image {
			blocks = append(blocks, capri.ContentBlock{"type": "image", "mimeType": "image/png", "data": "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jRZkAAAAASUVORK5CYII="})
		}
		if err := peer.Start(ctx, protocol.Prompt{ID: line, Blocks: blocks}); err != nil {
			t.Fatal(err)
		}
		var text strings.Builder
		for {
			select {
			case event := <-events:
				switch event.Type {
				case protocol.Text:
					text.WriteString(event.Text)
				case protocol.Done, protocol.Failed, protocol.Cancelled:
					return event.Type, text.String() + event.Text
				}
			case <-ctx.Done():
				t.Fatal(line, ctx.Err())
			}
		}
	}
	for _, line := range []string{"/plan inspect", "/goal inspect"} {
		kind, text := prompt(line, true)
		if kind != protocol.Failed || !strings.Contains(text, "当前模型不支持图片输入") {
			t.Fatal(line, kind, text)
		}
	}
	modes, err := peer.(protocol.ModeController).Modes(ctx, capri.ModePatch{})
	if err != nil || modes.Plan == nil || *modes.Plan {
		t.Fatal("rejected attachment changed plan mode", modes, err)
	}
	if kind, text := prompt("/goal status", false); kind != protocol.Done || !strings.Contains(text, "No goal is currently set") {
		t.Fatal("rejected attachment created a goal", kind, text)
	}
}
