package rpc

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
	"github.com/AgentsHarness/capri-host/internal/protocol"
)

const agyTestNative = "1b83525b-a0ba-49ed-b916-72f7d2574f08"

func agyTestUploadDir(t *testing.T, home, native string) string {
	t.Helper()
	brain := filepath.Join(home, ".gemini", "antigravity-cli", "brain", native)
	uploadDir := filepath.Join(brain, ".user_uploaded")
	if err := os.MkdirAll(uploadDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(brain, ".system_generated", "logs"), 0o700); err != nil {
		t.Fatal(err)
	}
	return uploadDir
}

func agyTestFileURI(path string) string {
	p := filepath.ToSlash(path)
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return "file://" + p
}

func TestAGYUploadName(t *testing.T) {
	root := t.TempDir()
	uploadDir := filepath.Join(root, "brain", agyTestNative, ".user_uploaded")
	inside := filepath.Join(uploadDir, "uploaded_media_1.jpg")
	other := filepath.Join(root, "brain", "c0407100-3e86-491f-b849-dadc8df1ba5d", ".user_uploaded", "uploaded_media_2.jpg")
	spaced := filepath.Join(uploadDir, "uploaded media.jpg")
	localhost := strings.Replace(agyTestFileURI(inside), "file://", "file://localhost", 1)
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{"absolute", inside, "uploaded_media_1.jpg"},
		{"file uri", agyTestFileURI(inside), "uploaded_media_1.jpg"},
		{"file uri localhost", localhost, "uploaded_media_1.jpg"},
		{"file uri escaped", strings.ReplaceAll(agyTestFileURI(spaced), " ", "%20"), "uploaded media.jpg"},
		{"other conversation", other, ""},
		{"parent traversal", filepath.Join(uploadDir, "..", "escape.jpg"), ""},
		{"nested", filepath.Join(uploadDir, "nested", "escape.jpg"), ""},
		{"relative", "uploaded_media_1.jpg", ""},
		{"remote host", strings.Replace(agyTestFileURI(inside), "file://", "file://example.com", 1), ""},
		{"https", "https://example.com/x.jpg", ""},
		{"nul", inside + "\x00.jpg", ""},
		{"empty", "  ", ""},
	}
	for _, tc := range cases {
		if got := agyUploadName(uploadDir, tc.raw); got != tc.want {
			t.Fatalf("%s: got %q want %q", tc.name, got, tc.want)
		}
	}
}

func TestAGYNormalizeImageMime(t *testing.T) {
	cases := []struct {
		mime, name, want string
	}{
		{"IMAGE/JPEG; charset=utf-8", "a.bin", "image/jpeg"},
		{"image/jpg", "a.jpg", "image/jpeg"},
		{"", "a.PNG", "image/png"},
		{"image/png", "a.jpg", "image/png"},
		{"image/gif", "", "image/gif"},
		{"image/webp", "a.avif", "image/webp"},
		{"application/pdf", "a.pdf", ""},
		{"", "a.avif", ""},
	}
	for _, tc := range cases {
		if got := agyNormalizeImageMime(tc.mime, tc.name); got != tc.want {
			t.Fatalf("%q %q: got %q want %q", tc.mime, tc.name, got, tc.want)
		}
	}
}

func TestAGYReadUploadPrompts(t *testing.T) {
	home := t.TempDir()
	uploadDir := agyTestUploadDir(t, home, agyTestNative)
	otherDir := agyTestUploadDir(t, home, "c0407100-3e86-491f-b849-dadc8df1ba5d")
	lines := []string{
		agyTestJSONLine(t, map[string]any{
			"type":    "GENERIC",
			"content": "tool",
			"media":   []any{map[string]any{"mime_type": "image/png", "uri": filepath.Join(uploadDir, "tool.png")}},
		}),
		agyTestJSONLine(t, map[string]any{
			"type": "USER_INPUT",
			"content": "<USER_REQUEST>\nlook at this\n</USER_REQUEST>\n" +
				"<ADDITIONAL_METADATA>ctx</ADDITIONAL_METADATA>",
			"media": []any{
				map[string]any{"mime_type": "image/jpeg", "uri": filepath.Join(uploadDir, "first.jpg")},
				map[string]any{"mimeType": "image/png", "uri": agyTestFileURI(filepath.Join(uploadDir, "second.png"))},
				map[string]any{"mime_type": "image/png", "uri": filepath.Join(otherDir, "escape.png")},
			},
		}),
		"{broken json",
		agyTestJSONLine(t, map[string]any{"type": "USER_INPUT", "content": "<USER_REQUEST> later </USER_REQUEST>"}),
		agyTestJSONLine(t, map[string]any{
			"type":    "USER_INPUT",
			"content": "<USER_REQUEST> path form </USER_REQUEST>",
			"media":   []any{map[string]any{"mime_type": "image/webp", "path": filepath.Join(uploadDir, "third.webp")}},
		}),
		agyTestJSONLine(t, map[string]any{
			"type":    "USER_INPUT",
			"content": "<USER_REQUEST> document </USER_REQUEST>",
			"media":   []any{map[string]any{"mime_type": "application/pdf", "uri": filepath.Join(uploadDir, "paper.pdf")}},
		}),
	}
	transcript := filepath.Join(home, ".gemini", "antigravity-cli", "brain", agyTestNative, ".system_generated", "logs", "transcript.jsonl")
	if err := os.WriteFile(transcript, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	prompts := agyReadUploadPrompts(uploadDir)
	if len(prompts) != 4 {
		t.Fatal(prompts)
	}
	if prompts[0].Text != "look at this" ||
		len(prompts[0].Images) != 2 ||
		prompts[0].Images[0] != (agyUploadedImage{Name: "first.jpg", MimeType: "image/jpeg"}) ||
		prompts[0].Images[1] != (agyUploadedImage{Name: "second.png", MimeType: "image/png"}) {
		t.Fatal(prompts[0])
	}
	if prompts[1].Text != "later" || len(prompts[1].Images) != 0 {
		t.Fatal(prompts[1])
	}
	if prompts[2].Text != "path form" || len(prompts[2].Images) != 1 || prompts[2].Images[0] != (agyUploadedImage{Name: "third.webp", MimeType: "image/webp"}) {
		t.Fatal(prompts[2])
	}
	if prompts[3].Text != "document" || len(prompts[3].Images) != 0 {
		t.Fatal(prompts[3])
	}
	if missing := agyReadUploadPrompts(t.TempDir()); missing != nil {
		t.Fatal(missing)
	}
}

func agyTestJSONLine(t *testing.T, value any) string {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestAGYUploadBlocks(t *testing.T) {
	home := t.TempDir()
	uploadDir := agyTestUploadDir(t, home, agyTestNative)
	if err := os.WriteFile(filepath.Join(uploadDir, "good.jpg"), []byte("jpeg-data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(uploadDir, "empty.jpg"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	big := filepath.Join(uploadDir, "big.jpg")
	if err := os.WriteFile(big, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(big, agyUploadMaxBytes+1); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(uploadDir, "dir.jpg"), 0o700); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(home, "outside.jpg")
	if err := os.WriteFile(outside, []byte("outside"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(uploadDir, "link.jpg")
	if err := os.Symlink(outside, link); err != nil {
		t.Logf("symlink unavailable: %v", err)
	}
	blocks := agyUploadBlocks(uploadDir, []agyUploadedImage{
		{Name: "good.jpg", MimeType: "image/jpeg"},
		{Name: "missing.jpg", MimeType: "image/jpeg"},
		{Name: "empty.jpg", MimeType: "image/jpeg"},
		{Name: "big.jpg", MimeType: "image/jpeg"},
		{Name: "dir.jpg", MimeType: "image/jpeg"},
		{Name: "link.jpg", MimeType: "image/jpeg"},
		{Name: "../outside.jpg", MimeType: "image/jpeg"},
	})
	want := []object{{"type": "image", "mimeType": "image/jpeg", "data": base64.StdEncoding.EncodeToString([]byte("jpeg-data"))}}
	if len(blocks) != 1 || blocks[0]["type"] != want[0]["type"] || blocks[0]["mimeType"] != want[0]["mimeType"] || blocks[0]["data"] != want[0]["data"] {
		t.Fatal(blocks)
	}
	if blocks := agyUploadBlocks(filepath.Join(home, "missing-dir"), []agyUploadedImage{{Name: "good.jpg", MimeType: "image/jpeg"}}); blocks != nil {
		t.Fatal(blocks)
	}
}

func TestAGYMatchUploadPrompt(t *testing.T) {
	prompts := []agyUploadPrompt{
		{Text: "first"},
		{Text: "repeat", Images: []agyUploadedImage{{Name: "a.jpg", MimeType: "image/jpeg"}}},
		{Text: "repeat", Images: []agyUploadedImage{{Name: "b.jpg", MimeType: "image/jpeg"}}},
	}
	cursor := 0
	if images := agyMatchUploadPrompt(prompts, &cursor, "  first "); len(images) != 0 || cursor != 1 {
		t.Fatal(images, cursor)
	}
	if images := agyMatchUploadPrompt(prompts, &cursor, "repeat"); len(images) != 1 || images[0].Name != "a.jpg" || cursor != 2 {
		t.Fatal(images, cursor)
	}
	if images := agyMatchUploadPrompt(prompts, &cursor, "repeat"); len(images) != 1 || images[0].Name != "b.jpg" || cursor != 3 {
		t.Fatal(images, cursor)
	}
	if images := agyMatchUploadPrompt(prompts, &cursor, "unknown"); images != nil || cursor != 3 {
		t.Fatal(images, cursor)
	}
	if images := agyMatchUploadPrompt(prompts, &cursor, "first"); images != nil || cursor != 3 {
		t.Fatal(images, cursor)
	}
}

func agyTestRow(prompt string, update object) object {
	return object{
		"method":    "session/update",
		"timestamp": 0,
		"params": object{
			"sessionId": "s1",
			"update":    update,
			"_meta":     object{"promptId": prompt},
		},
	}
}

func agyTestUserChunk(prompt, text string) object {
	return agyTestRow(prompt, object{"sessionUpdate": "user_message_chunk", "content": object{"type": "text", "text": text}})
}

func agyTestAgentChunk(prompt, text string) object {
	return agyTestRow(prompt, object{"sessionUpdate": "agent_message_chunk", "content": object{"type": "text", "text": text}})
}

func TestAGYInjectUserImages(t *testing.T) {
	home := t.TempDir()
	uploadDir := agyTestUploadDir(t, home, agyTestNative)
	for name, data := range map[string]string{"a.jpg": "A", "b.jpg": "B", "c.jpg": "C", "d.jpg": "D", "e.jpg": "E"} {
		if err := os.WriteFile(filepath.Join(uploadDir, name), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	prompts := []agyUploadPrompt{
		{Text: "skipped native prompt", Images: []agyUploadedImage{{Name: "a.jpg", MimeType: "image/jpeg"}}},
		{Text: "hello world", Images: []agyUploadedImage{{Name: "a.jpg", MimeType: "image/jpeg"}}},
		{Text: "plain follow-up"},
		{Text: "second", Images: []agyUploadedImage{{Name: "b.jpg", MimeType: "image/jpeg"}, {Name: "missing.jpg", MimeType: "image/png"}}},
		{Text: "third", Images: []agyUploadedImage{{Name: "c.jpg", MimeType: "image/jpeg"}}},
		{Text: "fourth", Images: []agyUploadedImage{{Name: "d.jpg", MimeType: "image/jpeg"}}},
		{Text: "", Images: []agyUploadedImage{{Name: "e.jpg", MimeType: "image/jpeg"}}},
	}
	rows := []object{
		agyTestUserChunk("agy-1", "hello "),
		agyTestUserChunk("agy-1", "world"),
		agyTestAgentChunk("agy-1", "reply"),
		agyTestUserChunk("agy-2", "plain follow-up"),
		agyTestAgentChunk("agy-2", "reply"),
		agyTestUserChunk("agy-3", "second"),
		agyTestAgentChunk("agy-3", "reply"),
		agyTestUserChunk("agy-4", "third"),
		agyTestRow("agy-4", object{"sessionUpdate": "user_message_chunk", "content": object{"type": "image", "mimeType": "image/png", "data": "existing"}}),
		agyTestAgentChunk("agy-4", "reply"),
		agyTestUserChunk("agy-5", "fourth"),
		agyTestAgentChunk("agy-5", "reply"),
		agyTestUserChunk("agy-6", ""),
		agyTestAgentChunk("agy-6", "reply"),
	}
	out := agyInjectUserImages("s1", rows, uploadDir, prompts)
	if len(out) != 18 {
		t.Fatal(len(out), out)
	}
	check := func(index int, prompt, file string) {
		t.Helper()
		row := out[index]
		params := stdio.Map(row["params"])
		update := stdio.Map(params["update"])
		content := stdio.Map(update["content"])
		if row["method"] != "session/update" || row["timestamp"] != 0 || params["sessionId"] != "s1" ||
			update["sessionUpdate"] != "user_message_chunk" || content["type"] != "image" ||
			stdio.Text(stdio.Map(params["_meta"])["promptId"]) != prompt || content["mimeType"] != "image/jpeg" ||
			content["data"] != base64.StdEncoding.EncodeToString([]byte(file)) {
			t.Fatalf("row %d: %v", index, row)
		}
	}
	check(2, "agy-1", "A")
	check(7, "agy-3", "B")
	check(13, "agy-5", "D")
	check(16, "agy-6", "E")
	encodedC := base64.StdEncoding.EncodeToString([]byte("C"))
	for i, row := range out {
		content := stdio.Map(stdio.Map(stdio.Map(row["params"])["update"])["content"])
		if content["data"] == encodedC {
			t.Fatalf("unexpected image C injected at row %d", i)
		}
	}
	if got := agyInjectUserImages("s1", rows, uploadDir, nil); len(got) != len(rows) {
		t.Fatal(len(got))
	}
}

func TestAGYUploadDir(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("agyHome reads os.UserHomeDir on Windows")
	}
	home := t.TempDir()
	driver := &Driver{Kind: "agy", Env: []string{"HOME=" + home}}
	want := filepath.Join(home, ".gemini", "antigravity-cli", "brain", agyTestNative, ".user_uploaded")
	if got := driver.agyUploadDir(agyTestNative); got != want {
		t.Fatal(got)
	}
	for _, invalid := range []string{"", "same-native-id", "../" + agyTestNative, agyTestNative + "/x"} {
		if got := driver.agyUploadDir(invalid); got != "" {
			t.Fatal(invalid, got)
		}
	}
}

func TestAGYReplayUserImages(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	if runtime.GOOS == "windows" {
		t.Setenv("USERPROFILE", home)
	} else {
		t.Setenv("HOME", home)
	}
	cwd := t.TempDir()
	uploadDir := agyTestUploadDir(t, home, agyTestNative)
	if err := os.WriteFile(filepath.Join(uploadDir, "pic.jpg"), []byte("jpeg-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	line := agyTestJSONLine(t, map[string]any{
		"type": "USER_INPUT",
		"content": "<USER_REQUEST>\nlook here\n</USER_REQUEST>\n" +
			"<ADDITIONAL_METADATA>The current working directory is " + cwd + "</ADDITIONAL_METADATA>",
		"media": []any{map[string]any{"mime_type": "image/jpeg", "uri": filepath.Join(uploadDir, "pic.jpg")}},
	})
	transcript := filepath.Join(home, ".gemini", "antigravity-cli", "brain", agyTestNative, ".system_generated", "logs", "transcript.jsonl")
	if err := os.WriteFile(transcript, []byte(line+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	driver := &Driver{Kind: "agy", Bin: bin, Env: []string{
		"HOME=" + home,
		"CAPRI_TEST_RPC_CHILD=agy",
		"CAPRI_TEST_AGY_CWD=" + cwd,
		"CAPRI_TEST_AGY_NATIVE=" + agyTestNative,
		"CAPRI_TEST_AGY_USER_TEXT=look here",
	}}
	rows, err := driver.Replay(ctx, protocol.HistorySource{ID: "s1", NativeID: agyTestNative, Cwd: cwd})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 7 {
		t.Fatal(len(rows), rows)
	}
	firstPrompt := stdio.Text(stdio.Map(stdio.Map(stdio.Map(rows[0]["params"])["_meta"]))["promptId"])
	firstText := stdio.Text(stdio.Map(stdio.Map(stdio.Map(rows[0]["params"])["update"])["content"])["text"])
	if firstPrompt == "" || firstText != "look here" {
		t.Fatal(firstPrompt, firstText)
	}
	params := stdio.Map(rows[1]["params"])
	update := stdio.Map(params["update"])
	content := stdio.Map(update["content"])
	if rows[1]["method"] != "session/update" || rows[1]["timestamp"] != 0 || params["sessionId"] != "s1" ||
		stdio.Text(stdio.Map(params["_meta"])["promptId"]) != firstPrompt || update["sessionUpdate"] != "user_message_chunk" ||
		content["type"] != "image" || content["mimeType"] != "image/jpeg" ||
		content["data"] != base64.StdEncoding.EncodeToString([]byte("jpeg-bytes")) {
		t.Fatal(rows[1])
	}
	if stdio.Map(stdio.Map(rows[2]["params"])["update"])["sessionUpdate"] != "agent_message_chunk" ||
		stdio.Map(stdio.Map(rows[3]["params"])["update"])["sessionUpdate"] != "turn_completed" ||
		stdio.Map(stdio.Map(rows[4]["params"])["update"])["sessionUpdate"] != "user_message_chunk" {
		t.Fatal(rows[2], rows[3], rows[4])
	}
	secondPrompt := stdio.Text(stdio.Map(stdio.Map(stdio.Map(rows[4]["params"])["_meta"]))["promptId"])
	if secondPrompt == "" || secondPrompt == firstPrompt ||
		stdio.Map(stdio.Map(rows[5]["params"])["update"])["sessionUpdate"] != "agent_message_chunk" ||
		stdio.Map(stdio.Map(rows[6]["params"])["update"])["sessionUpdate"] != "turn_completed" {
		t.Fatal(secondPrompt, rows)
	}
}
