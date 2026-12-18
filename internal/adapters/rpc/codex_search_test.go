package rpc

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

func TestCodexSearchPreviewsAndCancellation(t *testing.T) {
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	d := &Driver{Kind: "codex", Bin: bin, Env: []string{"CAPRI_TEST_RPC_CHILD=codex"}}
	peer, _, err := d.Open(ctx, protocol.OpenOptions{Cwd: t.TempDir()}, protocol.Sink{})
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	search, stop := context.WithCancel(ctx)
	defer stop()
	var preview []protocol.HistoryMatch
	_, err = d.SearchHistory(search, "wait", 4, func(hits []protocol.HistoryMatch) {
		preview = append(preview, hits...)
		stop()
	})
	if !errors.Is(err, context.Canceled) || len(preview) != 1 || preview[0].NativeID != "same-native-id" || !strings.HasPrefix(preview[0].Snippet, "capri-") {
		t.Fatal(preview, err)
	}
	// The fixture only keeps this peer alive after cancellation of the right request.
	hits, err := d.SearchHistory(ctx, "legacy", 1, nil)
	if err != nil || len(hits) != 1 || hits[0].Snippet != "legacy" {
		t.Fatal(hits, err)
	}
	if _, err = d.SearchHistory(ctx, "denied", 1, nil); err == nil || err.Error() != "denied" {
		t.Fatal("a rejected search must not fall back", err)
	}
}

func TestCodexOccurrencesUseVisibleTextAndUTF16(t *testing.T) {
	turns := []object{{"id": "turn", "items": []any{
		object{"type": "reasoning", "text": "cat"},
		object{"id": "user", "type": "userMessage", "content": []any{
			object{"type": "image", "url": "cat"}, object{"type": "text", "text": "😀猫Cat CAT"},
		}},
		object{"id": "answer", "type": "agentMessage", "text": strings.Repeat("猫", 60) + "cat" + strings.Repeat("狗", 60)},
	}}}
	page, err := findOccurrences(t.Context(), turns, "cat", 0, 2)
	if err != nil || page["nextCursor"] != "local:2" {
		t.Fatal(page, err)
	}
	matches := page["data"].([]object)
	if len(matches) != 2 || matches[0]["itemId"] != "user" || matches[1]["itemId"] != "user" {
		t.Fatal(matches)
	}
	for i, match := range matches {
		r := match["snippetMatchRange"].(object)
		if r["start"] != 3+4*i || r["end"] != 6+4*i {
			t.Fatal(match)
		}
	}
	page, err = findOccurrences(t.Context(), turns, "cat", 2, 2)
	if err != nil || page["nextCursor"] != nil {
		t.Fatal(page, err)
	}
	matches = page["data"].([]object)
	if len(matches) != 1 || matches[0]["itemId"] != "answer" || !utf8.ValidString(matches[0]["snippet"].(string)) {
		t.Fatal(matches)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := findOccurrences(ctx, turns, "cat", 0, 20); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
