package rpc

import (
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
)

const codexTestPNG = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="

func TestCodexUserImageBlocks(t *testing.T) {
	dir := t.TempDir()
	png, err := base64.StdEncoding.DecodeString(codexTestPNG)
	if err != nil {
		t.Fatal(err)
	}
	pngPath := filepath.Join(dir, "clip.png")
	if err := os.WriteFile(pngPath, png, 0600); err != nil {
		t.Fatal(err)
	}
	textPath := filepath.Join(dir, "note.txt")
	if err := os.WriteFile(textPath, []byte("plain text"), 0600); err != nil {
		t.Fatal(err)
	}
	largePath := filepath.Join(dir, "large.png")
	large, err := os.Create(largePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := large.Truncate(codexLocalImageMaxBytes + 1); err != nil {
		large.Close()
		t.Fatal(err)
	}
	large.Close()
	image := object{"type": "image", "mimeType": "image/png", "data": codexTestPNG}
	for _, tc := range []struct {
		name  string
		block object
		want  object
	}{
		{"projected url", object{"type": "image", "url": "data:image/png;base64,ZA=="}, object{"type": "image", "mimeType": "image/png", "data": "ZA=="}},
		{"rollout image_url", object{"type": "image", "image_url": "data:image/jpeg;base64,YQ=="}, object{"type": "image", "mimeType": "image/jpeg", "data": "YQ=="}},
		{"rollout image_url object", object{"type": "image", "image_url": object{"url": "data:image/webp;base64,Yg=="}}, object{"type": "image", "mimeType": "image/webp", "data": "Yg=="}},
		{"local image", object{"type": "localImage", "path": pngPath}, image},
		{"missing local image", object{"type": "localImage", "path": filepath.Join(dir, "gone.png")}, archiveText("[gone.png]")},
		{"non-image local file", object{"type": "localImage", "path": textPath}, archiveText("[note.txt]")},
		{"oversize local image", object{"type": "localImage", "path": largePath}, archiveText("[large.png]")},
		{"local audio", object{"type": "localAudio", "path": "/tmp/a.wav"}, archiveText("[a.wav]")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := codexUserBlock(tc.block); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestCodexRolloutUserImages(t *testing.T) {
	home := t.TempDir()
	dir := filepath.Join(home, "sessions")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	png, err := base64.StdEncoding.DecodeString(codexTestPNG)
	if err != nil {
		t.Fatal(err)
	}
	localPath := filepath.Join(t.TempDir(), "clip.png")
	if err := os.WriteFile(localPath, png, 0600); err != nil {
		t.Fatal(err)
	}
	dataURL := "data:image/png;base64," + codexTestPNG
	path := filepath.Join(dir, "rollout-2026-12-25T00-00-00-main.jsonl")
	log := fmt.Sprintf(`{"type":"session_meta","payload":{"id":"main","cwd":%q}}
{"type":"event_msg","payload":{"type":"task_started","turn_id":"turn"}}
{"type":"event_msg","payload":{"type":"item_completed","turn_id":"turn","item":{"type":"UserMessage","id":"u1","content":[{"type":"text","text":"look"},{"type":"image","image_url":%q},{"type":"localImage","path":%q}]}}}
{"type":"event_msg","payload":{"type":"task_complete","turn_id":"turn","completed_at":20,"duration_ms":10}}
`, home, dataURL, localPath)
	if err := os.WriteFile(path, []byte(log), 0600); err != nil {
		t.Fatal(err)
	}
	thread := object{"id": "main", "cwd": home, "path": path, "archiveHome": home}
	turns, err := codexRolloutTurns(t.Context(), thread, nil)
	if err != nil {
		t.Fatal(err)
	}
	var replay archiveReplay
	replay.codexEvents(turns, 0)
	var images []object
	for _, row := range replay.rows {
		update := stdio.Map(stdio.Map(row["params"])["update"])
		if update["sessionUpdate"] != "user_message_chunk" {
			continue
		}
		content := stdio.Map(update["content"])
		if content["type"] == "image" {
			images = append(images, content)
		}
	}
	want := object{"type": "image", "mimeType": "image/png", "data": codexTestPNG}
	if len(images) != 2 || !reflect.DeepEqual(images[0], want) || !reflect.DeepEqual(images[1], want) {
		t.Fatalf("images = %v, want 2 x %v", images, want)
	}
}
