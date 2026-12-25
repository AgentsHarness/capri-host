package rpc

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/adapters/stdio"
)

// agy stores user attachments next to the conversation brain. Its ACP
// session/load replay only sends user text, so reattach the referenced images
// from the native transcript.
const agyUploadMaxBytes = 8 << 20

var agyImageExtMimes = map[string]string{
	".jpg":  "image/jpeg",
	".jpeg": "image/jpeg",
	".png":  "image/png",
	".gif":  "image/gif",
	".webp": "image/webp",
}

type agyUploadedImage struct {
	Name     string
	MimeType string
}

type agyUploadPrompt struct {
	Text   string
	Images []agyUploadedImage
}

func agyNormalizeImageMime(mime, name string) string {
	mime = strings.ToLower(strings.TrimSpace(mime))
	if i := strings.IndexByte(mime, ';'); i >= 0 {
		mime = strings.TrimSpace(mime[:i])
	}
	switch mime {
	case "image/jpeg", "image/png", "image/gif", "image/webp":
		return mime
	case "image/jpg":
		return "image/jpeg"
	}
	return agyImageExtMimes[strings.ToLower(filepath.Ext(name))]
}

// agyUploadName resolves a transcript media reference to a single file name
// directly inside this conversation's upload directory.
func agyUploadName(uploadDir, rawURI string) string {
	raw := strings.TrimSpace(rawURI)
	if raw == "" {
		return ""
	}
	path := raw
	if strings.HasPrefix(strings.ToLower(raw), "file:") {
		parsed, err := url.Parse(raw)
		if err != nil || parsed.Scheme != "file" || parsed.Host != "" && !strings.EqualFold(parsed.Host, "localhost") || strings.ContainsRune(parsed.Path, 0) {
			return ""
		}
		path = parsed.Path
		if runtime.GOOS == "windows" {
			path = strings.TrimPrefix(path, "/")
		}
	}
	if strings.ContainsRune(path, 0) || !filepath.IsAbs(path) {
		return ""
	}
	rel, err := filepath.Rel(filepath.Clean(uploadDir), filepath.Clean(path))
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || strings.ContainsAny(rel, `/\`) {
		return ""
	}
	return rel
}

func (d *Driver) agyUploadDir(nativeID string) string {
	if !agyConversationID.MatchString(nativeID) {
		return ""
	}
	path, err := d.agySummaryPath()
	if err != nil {
		return ""
	}
	return filepath.Join(filepath.Dir(path), "brain", nativeID, ".user_uploaded")
}

// agyReadUploadPrompts lists every USER_INPUT prompt in transcript order. Entries
// without usable images stay in the list so text matching keeps its position.
func agyReadUploadPrompts(uploadDir string) []agyUploadPrompt {
	if uploadDir == "" {
		return nil
	}
	root, err := os.OpenRoot(filepath.Join(filepath.Dir(uploadDir), ".system_generated"))
	if err != nil {
		return nil
	}
	defer root.Close()
	info, err := root.Lstat("logs/transcript.jsonl")
	if err != nil || !info.Mode().IsRegular() {
		return nil
	}
	file, err := root.Open("logs/transcript.jsonl")
	if err != nil {
		return nil
	}
	defer file.Close()
	var prompts []agyUploadPrompt
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 64<<10), 64<<20)
	for scanner.Scan() {
		line := scanner.Bytes()
		if !bytes.Contains(line, []byte("USER_INPUT")) {
			continue
		}
		var entry struct {
			Type    string `json:"type"`
			Content string `json:"content"`
			Media   []struct {
				MimeType      string `json:"mime_type"`
				CamelMimeType string `json:"mimeType"`
				URI           string `json:"uri"`
				Path          string `json:"path"`
			} `json:"media"`
		}
		if json.Unmarshal(line, &entry) != nil || entry.Type != "USER_INPUT" {
			continue
		}
		var images []agyUploadedImage
		for _, media := range entry.Media {
			name := agyUploadName(uploadDir, cmp.Or(media.URI, media.Path))
			if name == "" {
				continue
			}
			mime := agyNormalizeImageMime(cmp.Or(media.MimeType, media.CamelMimeType), name)
			if mime == "" {
				continue
			}
			images = append(images, agyUploadedImage{Name: name, MimeType: mime})
		}
		prompts = append(prompts, agyUploadPrompt{Text: agyCleanUserText(entry.Content), Images: images})
	}
	return prompts
}

func agyUploadBlocks(uploadDir string, images []agyUploadedImage) []object {
	if uploadDir == "" || len(images) == 0 {
		return nil
	}
	root, err := os.OpenRoot(uploadDir)
	if err != nil {
		return nil
	}
	defer root.Close()
	var blocks []object
	for _, image := range images {
		if image.Name == "" || strings.ContainsAny(image.Name, `/\`) {
			continue
		}
		info, err := root.Lstat(image.Name)
		if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > agyUploadMaxBytes {
			continue
		}
		file, err := root.Open(image.Name)
		if err != nil {
			continue
		}
		data, err := io.ReadAll(io.LimitReader(file, agyUploadMaxBytes+1))
		file.Close()
		if err != nil || len(data) == 0 || len(data) > agyUploadMaxBytes {
			continue
		}
		blocks = append(blocks, object{"type": "image", "mimeType": image.MimeType, "data": base64.StdEncoding.EncodeToString(data)})
	}
	return blocks
}

func agyMatchUploadPrompt(prompts []agyUploadPrompt, cursor *int, text string) []agyUploadedImage {
	text = strings.TrimSpace(text)
	for i := *cursor; i < len(prompts); i++ {
		if prompts[i].Text == text {
			*cursor = i + 1
			return prompts[i].Images
		}
	}
	return nil
}

func agyContentText(value any) string {
	switch content := value.(type) {
	case string:
		return content
	case []any:
		var text strings.Builder
		for _, part := range content {
			text.WriteString(agyContentText(part))
		}
		return text.String()
	case map[string]any:
		if text, ok := content["text"].(string); ok {
			return text
		}
		if inner, ok := content["content"]; ok {
			return agyContentText(inner)
		}
	}
	return ""
}

func agyContentHasImage(value any) bool {
	switch content := value.(type) {
	case []any:
		for _, part := range content {
			if agyContentHasImage(part) {
				return true
			}
		}
	case map[string]any:
		if content["type"] == "image" && stdio.Text(content["data"]) != "" {
			return true
		}
		if inner, ok := content["content"]; ok {
			return agyContentHasImage(inner)
		}
	}
	return false
}

// agyInjectUserImages appends image chunks to the replayed prompt they belong
// to. Prompts that already carry image blocks only advance the transcript
// cursor so future agy versions do not get duplicate images.
func agyInjectUserImages(sourceID string, rows []object, uploadDir string, prompts []agyUploadPrompt) []object {
	if len(rows) == 0 || len(prompts) == 0 {
		return rows
	}
	type promptGroup struct {
		prompt   string
		text     strings.Builder
		images   bool
		lastUser int
	}
	var groups []*promptGroup
	var current *promptGroup
	for i, row := range rows {
		params := stdio.Map(row["params"])
		update := stdio.Map(params["update"])
		if update["sessionUpdate"] != "user_message_chunk" {
			current = nil
			continue
		}
		prompt := stdio.Text(stdio.Map(params["_meta"])["promptId"])
		if current == nil || current.prompt != prompt {
			current = &promptGroup{prompt: prompt}
			groups = append(groups, current)
		}
		current.text.WriteString(agyContentText(update["content"]))
		if agyContentHasImage(update["content"]) {
			current.images = true
		}
		current.lastUser = i
	}
	cursor := 0
	after := map[int][]object{}
	for _, group := range groups {
		uploaded := agyMatchUploadPrompt(prompts, &cursor, group.text.String())
		if group.images {
			continue
		}
		blocks := agyUploadBlocks(uploadDir, uploaded)
		if len(blocks) == 0 {
			continue
		}
		injected := make([]object, 0, len(blocks))
		for _, block := range blocks {
			injected = append(injected, object{
				"method":    "session/update",
				"timestamp": 0,
				"params": object{
					"sessionId": sourceID,
					"update":    object{"sessionUpdate": "user_message_chunk", "content": block},
					"_meta":     object{"promptId": group.prompt},
				},
			})
		}
		after[group.lastUser] = injected
	}
	if len(after) == 0 {
		return rows
	}
	out := make([]object, 0, len(rows)+len(after))
	for i, row := range rows {
		out = append(out, row)
		out = append(out, after[i]...)
	}
	return out
}
